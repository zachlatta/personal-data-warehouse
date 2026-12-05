package feed

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/tool"
)

func mustURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func call(t *testing.T, tools []tool.Tool, name string, input any) map[string]any {
	t.Helper()
	raw, _ := json.Marshal(input)
	for _, tl := range tools {
		if tl.Name() != name {
			continue
		}
		out, isErr, err := tl.Invoke(context.Background(), raw)
		if err != nil || isErr {
			t.Fatalf("%s: %v %v", name, err, out)
		}
		data, _ := json.Marshal(out)
		var decoded map[string]any
		_ = json.Unmarshal(data, &decoded)
		return decoded
	}
	t.Fatalf("no tool %s", name)
	return nil
}

func callErr(t *testing.T, tools []tool.Tool, name string, input any) error {
	t.Helper()
	raw, _ := json.Marshal(input)
	for _, tl := range tools {
		if tl.Name() == name {
			_, _, err := tl.Invoke(context.Background(), raw)
			return err
		}
	}
	t.Fatalf("no tool %s", name)
	return nil
}

// Invoked by tests/test_feed.py against a schema the Python ensure path
// provisioned, so the Go module and feed.py cannot drift apart.
func TestPostgresFeedEndToEnd(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	feedEndToEnd(t, store, tools, now)
}

// Rich cards against the provisioned schema: a media carousel and an
// embedded X post round-trip whole, and an x.com url pushed bare is embedded
// through the resolver.
func TestPostgresFeedRichCards(t *testing.T) {
	store, _ := postgresStore(t)
	tools := Tools(store)
	// Rich cards: a media carousel and an embedded X post, read back whole;
	// an x.com url pushed bare is embedded through the resolver.
	store.ResolveX = func(_ context.Context, u string) (*Embed, error) {
		return &Embed{Post: Post{Type: EmbedTypeXPost, URL: u, AuthorName: "Ada", AuthorHandle: "ada", Text: "posted",
			CreatedAt: "2026-10-20T12:00:00Z", Media: []Media{{Type: "image", URL: "https://pbs.twimg.com/a.jpg"}}}}, nil
	}
	call(t, tools, "feed_push", map[string]any{"source": "x", "items": []map[string]any{
		{"url": "https://x.com/ada/status/123456789"},
		{"title": "Gallery", "media": []map[string]any{{"url": "https://example.com/a.jpg"}, {"type": "video", "url": "https://example.com/v.mp4", "thumbnail_url": "https://example.com/v.jpg"}}},
	}})
	store.ResolveX = nil
	rich := call(t, tools, "feed_list", map[string]any{"source": "x"})["items"].([]any)
	byTitle := map[string]map[string]any{}
	for _, raw := range rich {
		item := raw.(map[string]any)
		byTitle[item["title"].(string)] = item
	}
	xCard := byTitle[""]
	if xCard == nil || xCard["embed"].(map[string]any)["author_handle"] != "ada" || xCard["author"] != "Ada" || xCard["site"] != "X" {
		t.Fatalf("embedded X post: %v", rich)
	}
	if media := byTitle["Gallery"]["media"].([]any); len(media) != 2 || media[0].(map[string]any)["type"] != "image" ||
		media[1].(map[string]any)["thumbnail_url"] != "https://example.com/v.jpg" {
		t.Fatalf("media: %v", media)
	}
	call(t, tools, "feed_update", map[string]any{"item_id": "x:https://x.com/ada/status/123456789", "clear": []string{"embed"}})
	cleared := call(t, tools, "feed_list", map[string]any{"item_ids": []string{"x:https://x.com/ada/status/123456789"}})["items"].([]any)[0].(map[string]any)
	if _, has := cleared["embed"]; has {
		t.Fatalf("clearing embed: %v", cleared)
	}

	if _, err := store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'x'")); err != nil {
		t.Fatal(err)
	}
}

func postgresStore(t *testing.T) (*Store, time.Time) {
	t.Helper()
	databaseURL := os.Getenv("PDW_FEED_TEST_URL")
	if databaseURL == "" {
		t.Skip("run through tests/test_feed.py for managed Postgres")
	}
	var relations map[string]string
	if err := json.Unmarshal([]byte(os.Getenv("PDW_FEED_TEST_RELATIONS")), &relations); err != nil {
		t.Fatal(err)
	}
	store, err := NewStore(databaseURL, 30*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	store.Expand = func(q string) string {
		// Longest names first: @feed_items must not eat @feed_items_x.
		for _, name := range []string{"marts_feed_item_engagement", "marts_feed_source_engagement", "marts_feed_sessions", "feed_item_versions", "feed_items", "feed_events", "timeline_events"} {
			q = strings.ReplaceAll(q, "@"+name, relations[name])
		}
		return q
	}
	now := time.Now().UTC().Truncate(time.Second)
	store.Now = func() time.Time { return now }
	return store, now
}

func feedEndToEnd(t *testing.T, store *Store, tools []tool.Tool, now time.Time) {
	t.Helper()

	// Push: a batch, idempotent on (source, key).
	pushed := call(t, tools, "feed_push", map[string]any{"source": "hn", "items": []map[string]any{
		{"title": "First", "url": "https://example.com/1", "score": 2, "tags": []string{"ai", "ai", "x\"y"}},
		{"title": "Second", "url": "https://example.com/2", "image_url": "https://example.com/2.jpg",
			"links": []map[string]any{{"url": "https://example.com/2-paper", "title": "Paper"}, {"url": "https://example.com/2"}}},
		{"source": "muse", "title": "Agent card", "body": "**why** it matters", "expires_at": "7d"},
	}})
	if pushed["created"] != float64(3) || pushed["updated"] != float64(0) {
		t.Fatalf("push: %v", pushed)
	}
	again := call(t, tools, "feed_push", map[string]any{"items": []map[string]any{
		{"source": "hn", "title": "First, edited", "url": "https://example.com/1", "tags": []string{"ai", "ai", "x\"y"}},
	}})
	if again["created"] != float64(0) || again["updated"] != float64(1) {
		t.Fatalf("re-push: %v", again)
	}
	listed := call(t, tools, "feed_list", map[string]any{"item_ids": []string{"hn:https://example.com/1"}})
	first := listed["items"].([]any)[0].(map[string]any)
	if first["title"] != "First, edited" || first["score"] != float64(2) || first["site"] != "example.com" {
		t.Fatalf("a re-push without a score must keep it: %v", first)
	}
	if tags := first["tags"].([]any); len(tags) != 2 || tags[1] != "x\"y" {
		t.Fatalf("tags: %v", tags)
	}
	if err := callErr(t, tools, "feed_push", map[string]any{"items": []map[string]any{{"title": "no source"}}}); err == nil ||
		!strings.Contains(err.Error(), "source is required") {
		t.Fatalf("missing source: %v", err)
	}

	links := call(t, tools, "feed_list", map[string]any{"item_ids": []string{"hn:https://example.com/2"}})["items"].([]any)[0].(map[string]any)["links"].([]any)
	if len(links) != 1 || links[0].(map[string]any)["title"] != "Paper" || links[0].(map[string]any)["site"] != "example.com" {
		t.Fatalf("links (the main url is not repeated): %v", links)
	}

	// The dedupe check before a push: is this url already a card (its url,
	// its key, or one of its links)? Paging --all for it missed cards past
	// the newest few hundred and re-pushed them.
	byURL := call(t, tools, "feed_list", map[string]any{"urls": []string{"https://example.com/2-paper", "https://example.com/1", "https://example.com/none"}})
	if got := titles(byURL); got != "First, edited,Second" && got != "Second,First, edited" {
		t.Fatalf("urls filter: %s", got)
	}

	// Update, rank, remove.
	call(t, tools, "feed_update", map[string]any{"item_id": "hn:https://example.com/2", "title": "Second, better", "score": 1})
	if err := callErr(t, tools, "feed_update", map[string]any{"item_id": "hn:nope", "title": "x"}); err == nil {
		t.Fatal("updating an unknown item must fail")
	}
	call(t, tools, "feed_rank", map[string]any{"order": []string{"muse:" + mustKey(t, store, "muse"), "hn:https://example.com/2", "hn:https://example.com/1"}})
	feed := call(t, tools, "feed_list", map[string]any{"view": "feed"})
	if got := titles(feed); got != "Agent card,Second, better,First, edited" {
		t.Fatalf("ranked feed: %s", got)
	}

	// A client: GET the feed and POST engagement, behind the app's auth.
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest("GET", APIPath+"?limit=2", nil))
	var page feedResponse
	if err := json.Unmarshal(res.Body.Bytes(), &page); err != nil || res.Code != 200 || len(page.Items) != 2 {
		t.Fatalf("GET feed: %d %s", res.Code, res.Body.String())
	}
	events := map[string]any{"device": "iPhone", "events": []map[string]any{
		{"event_id": "e1", "type": "session_start", "session_id": "s1", "occurred_at": now.Add(-time.Minute)},
		{"event_id": "e2", "type": "impression", "item_id": "hn:https://example.com/1", "session_id": "s1", "occurred_at": now, "dwell_ms": 300, "visible_fraction": 1, "position": 2},
		{"event_id": "e3", "type": "impression", "item_id": "hn:https://example.com/2", "session_id": "s1", "occurred_at": now, "dwell_ms": 4000, "visible_fraction": 0.9},
		{"event_id": "e4", "type": "open", "item_id": "hn:https://example.com/2", "session_id": "s1", "occurred_at": now, "metadata": map[string]any{"mode": "reader"}},
		{"event_id": "e5", "type": "close", "item_id": "hn:https://example.com/2", "session_id": "s1", "occurred_at": now, "dwell_ms": 60000},
		{"event_id": "e6", "type": "open", "item_id": "hn:https://example.com/2", "session_id": "s1", "occurred_at": now, "metadata": map[string]any{"mode": "browser", "url": "https://example.com/2-paper", "link_index": 1}},
		{"event_id": "e7", "type": "dismiss", "item_id": "hn:https://example.com/1", "session_id": "s1", "occurred_at": now, "metadata": map[string]any{"reason": "less_like_this"}},
	}}
	post := func(body any) *httptest.ResponseRecorder {
		raw, _ := json.Marshal(body)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
		return rec
	}
	if rec := post(events); rec.Code != 200 || !strings.Contains(rec.Body.String(), `"accepted":7`) {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}
	if rec := post(events); !strings.Contains(rec.Body.String(), `"duplicates":7`) {
		t.Fatalf("a retried batch must be all duplicates: %s", rec.Body.String())
	}
	for _, kind := range []string{"stare", "upvote"} {
		if rec := post(map[string]any{"events": []map[string]any{{"event_id": "bad", "type": kind, "item_id": "x", "occurred_at": now}}}); rec.Code != 400 {
			t.Fatalf("type %s must be a 400: %d %s", kind, rec.Code, rec.Body.String())
		}
	}

	// Seen and dismissed cards leave the feed; engagement reads back.
	feed = call(t, tools, "feed_list", map[string]any{"view": "feed"})
	if got := titles(feed); got != "Agent card" {
		t.Fatalf("a seen card is still in the feed: %s", got)
	}
	second := call(t, tools, "feed_list", map[string]any{"item_ids": []string{"hn:https://example.com/2"}})["items"].([]any)[0].(map[string]any)
	engagement := second["engagement"].(map[string]any)
	// 2 opens x2 + 0.4 for 4 s on screen + 1 for a minute reading = 5.4
	if engagement["opens"] != float64(2) || engagement["links_opened"] != float64(1) || engagement["read_ms"] != float64(60000) ||
		engagement["engaged"] != true || engagement["dwell_ms"] != float64(4000) || engagement["engagement_score"] != 5.4 {
		t.Fatalf("engagement: %v", engagement)
	}
	stats := call(t, tools, "feed_stats", map[string]any{"since": "1d"})
	if byType := stats["events_by_type"].(map[string]any); byType["impression"] != float64(2) || byType["dismiss"] != float64(1) {
		t.Fatalf("events_by_type: %v", byType)
	}
	if stats["sessions"] != float64(1) || len(stats["sources"].([]any)) != 2 || len(stats["top_items"].([]any)) != 1 {
		t.Fatalf("stats: %v", stats)
	}
	got := call(t, tools, "feed_events", map[string]any{"types": []string{"dismiss"}})
	if got["count"] != float64(1) {
		t.Fatalf("events: %v", got)
	}
	ev := got["events"].([]any)[0].(map[string]any)
	if ev["device"] != "iPhone" || ev["metadata"].(map[string]any)["reason"] != "less_like_this" {
		t.Fatalf("event: %v", ev)
	}

	// Remove a whole source; re-pushing brings a card back.
	removed := call(t, tools, "feed_remove", map[string]any{"source": "muse", "reason": "test"})
	if removed["removed"] != float64(1) {
		t.Fatalf("remove: %v", removed)
	}
	if got := titles(call(t, tools, "feed_list", map[string]any{"view": "feed"})); got != "" {
		t.Fatalf("after remove: %s", got)
	}
	call(t, tools, "feed_push", map[string]any{"items": []map[string]any{{"source": "muse", "title": "Agent card", "body": "**why** it matters"}}})
	if got := titles(call(t, tools, "feed_list", map[string]any{"source": "muse"})); got != "Agent card" {
		t.Fatalf("re-push did not revive: %s", got)
	}
}

func mustKey(t *testing.T, store *Store, source string) string {
	t.Helper()
	items, err := store.List(context.Background(), ListOptions{Source: source, Limit: 1})
	if err != nil || len(items) != 1 {
		t.Fatalf("key for %s: %v %v", source, items, err)
	}
	return items[0].Key
}

func titles(out map[string]any) string {
	parts := []string{}
	for _, item := range out["items"].([]any) {
		parts = append(parts, item.(map[string]any)["title"].(string))
	}
	return strings.Join(parts, ",")
}

// Runs after the end-to-end test on the same schema, under its own source.
func TestPostgresFeedVersioning(t *testing.T) {
	store, _ := postgresStore(t)
	tools := Tools(store)
	id := "ver:a"
	history := func() []any {
		t.Helper()
		return call(t, tools, "feed_history", map[string]any{"item_id": id})["versions"].([]any)
	}
	versionOf := func(v any) map[string]any { return v.(map[string]any) }

	call(t, tools, "feed_push", map[string]any{"source": "ver", "agent": "picker", "items": []map[string]any{
		{"key": "a", "title": "One", "body": "first body", "url": "https://example.com/a", "tags": []string{"x"}},
		{"key": "b", "title": "Two"},
	}})
	unchanged := call(t, tools, "feed_push", map[string]any{"source": "ver", "items": []map[string]any{
		{"key": "a", "title": "One", "body": "first body", "url": "https://example.com/a", "tags": []string{"x"}},
	}})
	if unchanged["unchanged"] != float64(1) || len(history()) != 1 {
		t.Fatalf("a re-push that changes nothing must write no version: %v %v", unchanged, history())
	}

	// Edit every field kind, clear some, and see each step in the history.
	call(t, tools, "feed_update", map[string]any{"item_id": id, "title": "One, edited", "reason": "typo", "agent": "editor"})
	call(t, tools, "feed_update", map[string]any{"item_id": id, "clear": []string{"body", "tags", "url"}})
	if err := callErr(t, tools, "feed_update", map[string]any{"item_id": id, "title": "x", "clear": []string{"title"}}); err == nil {
		t.Fatal("setting and clearing one field must be refused")
	}
	if err := callErr(t, tools, "feed_update", map[string]any{"item_id": "ver:nope", "title": "x"}); err == nil {
		t.Fatal("editing an unknown card must fail")
	}
	call(t, tools, "feed_rank", map[string]any{"scores": map[string]float64{id: 5}, "reason": "top pick"})
	call(t, tools, "feed_remove", map[string]any{"item_id": id, "reason": "stale"})
	versions := history()
	actions := []string{}
	for _, v := range versions {
		actions = append(actions, versionOf(v)["action"].(string))
	}
	if strings.Join(actions, ",") != "remove,rank,update,update,create" {
		t.Fatalf("history newest first: %v", actions)
	}
	edit := versionOf(versions[3])
	if edit["agent"] != "editor" || edit["reason"] != "typo" || edit["actor"] == "" {
		t.Fatalf("provenance: %v", edit)
	}
	if diff := edit["diff"].(map[string]any)["title"].(map[string]any); diff["from"] != "One" || diff["to"] != "One, edited" {
		t.Fatalf("diff: %v", edit["diff"])
	}
	cleared := versionOf(versions[2])["changed_fields"].([]any)
	if len(cleared) != 3 {
		t.Fatalf("clear changed: %v", cleared)
	}
	if versionOf(versions[4])["agent"] != "picker" {
		t.Fatalf("push agent: %v", versions[4])
	}

	// get: now (removed, still readable) and as it was at version 1.
	now := call(t, tools, "feed_get", map[string]any{"item_id": id})
	item := now["item"].(map[string]any)
	if item["removed_at"] == nil || item["body"] != nil || item["version"] != float64(5) || now["versions"] != float64(5) {
		t.Fatalf("get now: %v", now)
	}
	v1 := call(t, tools, "feed_get", map[string]any{"item_id": id, "version": 1})["version"].(map[string]any)["snapshot"].(map[string]any)
	if v1["title"] != "One" || v1["body"] != "first body" {
		t.Fatalf("get v1: %v", v1)
	}

	// restore: undo the removal (content stays), then put version 1 back.
	restored := call(t, tools, "feed_restore", map[string]any{"item_id": id})
	if restored["restored"] != float64(1) {
		t.Fatalf("restore: %v", restored)
	}
	got := call(t, tools, "feed_get", map[string]any{"item_id": id})["item"].(map[string]any)
	if got["removed_at"] != nil || got["title"] != "One, edited" {
		t.Fatalf("after restore: %v", got)
	}
	call(t, tools, "feed_restore", map[string]any{"item_id": id, "version": 1, "reason": "liked the original"})
	got = call(t, tools, "feed_get", map[string]any{"item_id": id})["item"].(map[string]any)
	if got["title"] != "One" || got["body"] != "first body" || got["score"] != float64(0) || got["version"] != float64(7) {
		t.Fatalf("after restore to v1: %v", got)
	}
	latest := versionOf(history()[0])
	if latest["action"] != "restore" || latest["restored_from"] != float64(1) || latest["reason"] != "liked the original" {
		t.Fatalf("restore version: %v", latest)
	}
	if len(history()) != 7 {
		t.Fatalf("every version persists: %d", len(history()))
	}

	// Bulk by source: edit, remove, restore.
	bulk := call(t, tools, "feed_update", map[string]any{"source": "ver", "expires_at": "2d"})
	if bulk["updated"] != float64(2) {
		t.Fatalf("bulk update: %v", bulk)
	}
	if n := call(t, tools, "feed_remove", map[string]any{"source": "ver"})["removed"]; n != float64(2) {
		t.Fatalf("bulk remove: %v", n)
	}
	if n := call(t, tools, "feed_restore", map[string]any{"source": "ver"})["restored"]; n != float64(2) {
		t.Fatalf("bulk restore: %v", n)
	}

	// A card deleted outright (plain SQL) is a tombstone that restores.
	if _, err := store.DB.Exec(store.q("DELETE FROM @feed_items WHERE item_id = 'ver:b'")); err != nil {
		t.Fatal(err)
	}
	gone := call(t, tools, "feed_get", map[string]any{"item_id": "ver:b"})
	if gone["deleted"] != true || gone["version"].(map[string]any)["action"] != "delete" {
		t.Fatalf("deleted card: %v", gone)
	}
	call(t, tools, "feed_restore", map[string]any{"item_id": "ver:b"})
	back := call(t, tools, "feed_get", map[string]any{"item_id": "ver:b"})["item"].(map[string]any)
	if back["title"] != "Two" || back["removed_at"] != nil {
		t.Fatalf("restored from tombstone: %v", back)
	}
	recent := call(t, tools, "feed_history", map[string]any{"source": "ver", "limit": 3})
	if recent["count"] != float64(3) {
		t.Fatalf("source history: %v", recent)
	}
}

// The read-later queue: a card goes in from the phone or from an agent he
// asked, stays after it leaves the feed, and comes out on unsave.
func TestPostgresFeedSavedQueue(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "saveq", "items": []map[string]any{
		{"title": "Watch later", "url": "https://example.com/watch"},
		{"title": "Changed my mind", "url": "https://example.com/meh"},
	}})
	watch, meh := "saveq:https://example.com/watch", "saveq:https://example.com/meh"
	saved := func() []string {
		ids := []string{}
		for _, item := range call(t, tools, "feed_list", map[string]any{"view": "saved"})["items"].([]any) {
			ids = append(ids, item.(map[string]any)["item_id"].(string))
		}
		return ids
	}
	if got := saved(); len(got) != 0 {
		t.Fatalf("nothing is saved yet: %v", got)
	}
	if out := call(t, tools, "feed_save", map[string]any{"item_id": watch, "agent": "voice-memo", "reason": "Zach asked"}); out["saved"] != float64(1) {
		t.Fatalf("feed_save: %v", out)
	}
	if err := callErr(t, tools, "feed_save", map[string]any{"item_ids": []string{"saveq:nope"}}); err == nil {
		t.Fatal("saving an unknown card must fail")
	}
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": []map[string]any{
		{"event_id": "sq1", "type": "save", "item_id": meh, "occurred_at": now.Add(time.Second)},
		{"event_id": "sq2", "type": "unsave", "item_id": meh, "occurred_at": now.Add(2 * time.Second)},
	}})
	if rec := httptest.NewRecorder(); func() bool {
		mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
		return rec.Code != 200
	}() {
		t.Fatalf("POST save events: %d %s", rec.Code, rec.Body.String())
	}
	if got := strings.Join(saved(), ","); got != watch {
		t.Fatalf("saved view: %s", got)
	}
	item := call(t, tools, "feed_list", map[string]any{"item_ids": []string{watch}})["items"].([]any)[0].(map[string]any)
	if e := item["engagement"].(map[string]any); e["saved"] != true || e["saved_at"] == nil || e["engaged"] != true || e["engagement_score"] != float64(3) {
		t.Fatalf("a saved card's engagement: %v", e)
	}
	// The heart: the latest of like and unlike, and it scores 5.
	raw, _ = json.Marshal(map[string]any{"events": []map[string]any{
		{"event_id": "lk1", "type": "like", "item_id": meh, "occurred_at": now.Add(3 * time.Second)},
		{"event_id": "lk2", "type": "unlike", "item_id": meh, "occurred_at": now.Add(4 * time.Second)},
		{"event_id": "lk3", "type": "like", "item_id": meh, "occurred_at": now.Add(5 * time.Second)},
	}})
	if rec := httptest.NewRecorder(); func() bool {
		mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
		return rec.Code != 200
	}() {
		t.Fatalf("POST like events: %d %s", rec.Code, rec.Body.String())
	}
	liked := call(t, tools, "feed_list", map[string]any{"item_ids": []string{meh}})["items"].([]any)[0].(map[string]any)
	if e := liked["engagement"].(map[string]any); e["liked"] != true || e["liked_at"] == nil || e["engaged"] != true || e["engagement_score"] != float64(5) {
		t.Fatalf("a liked card's engagement: %v", e)
	}
	events := call(t, tools, "feed_events", map[string]any{"item_id": watch, "types": []string{"save"}})["events"].([]any)
	if meta := events[0].(map[string]any)["metadata"].(map[string]any); meta["via"] != "agent" || meta["agent"] != "voice-memo" {
		t.Fatalf("an agent's save says so: %v", meta)
	}

	// A client gets the queue with the feed, and it outlives a removal.
	call(t, tools, "feed_remove", map[string]any{"item_id": watch, "reason": "stale"})
	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest("GET", APIPath, nil))
	var page feedResponse
	if err := json.Unmarshal(res.Body.Bytes(), &page); err != nil || len(page.Saved) != 1 || page.Saved[0].ItemID != watch {
		t.Fatalf("GET feed saved: %d %s", res.Code, res.Body.String())
	}
	store.Now = func() time.Time { return now.Add(time.Minute) }
	call(t, tools, "feed_save", map[string]any{"item_id": watch, "unsave": true})
	if got := saved(); len(got) != 0 {
		t.Fatalf("unsave empties the queue: %v", got)
	}
}

// The feed never runs dry (Zach, 2026-10-21): after the unseen cards come
// seen ones he passed over, least seen first, marked resurfaced; cards he
// engaged with, saved or dismissed never come back.
func TestPostgresFeedResurfacesSeenCardsWhenUnseenRunOut(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	ids := map[string]string{}
	items := []map[string]any{}
	for _, name := range []string{"fresh", "glanced", "twice", "read", "saved", "dismissed"} {
		url := "https://example.com/resurface/" + name
		ids[name] = "resurf:" + url
		items = append(items, map[string]any{"title": name, "url": url})
	}
	call(t, tools, "feed_push", map[string]any{"source": "resurf", "items": items})
	at := func(d time.Duration) time.Time { return now.Add(d) }
	events := []map[string]any{
		{"event_id": "rs1", "type": "impression", "item_id": ids["glanced"], "occurred_at": at(time.Second), "dwell_ms": 400},
		{"event_id": "rs2", "type": "impression", "item_id": ids["twice"], "occurred_at": at(-time.Hour), "dwell_ms": 400},
		{"event_id": "rs3", "type": "impression", "item_id": ids["twice"], "occurred_at": at(-time.Minute), "dwell_ms": 400},
		{"event_id": "rs4", "type": "impression", "item_id": ids["read"], "occurred_at": at(time.Second), "dwell_ms": 400},
		{"event_id": "rs5", "type": "open", "item_id": ids["read"], "occurred_at": at(time.Second)},
		{"event_id": "rs6", "type": "impression", "item_id": ids["saved"], "occurred_at": at(time.Second), "dwell_ms": 400},
		{"event_id": "rs7", "type": "save", "item_id": ids["saved"], "occurred_at": at(time.Second)},
		{"event_id": "rs8", "type": "impression", "item_id": ids["dismissed"], "occurred_at": at(time.Second), "dwell_ms": 400},
		{"event_id": "rs9", "type": "dismiss", "item_id": ids["dismissed"], "occurred_at": at(time.Second)},
	}
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": events})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}

	res := httptest.NewRecorder()
	mux.ServeHTTP(res, httptest.NewRequest("GET", APIPath, nil))
	var page feedResponse
	if err := json.Unmarshal(res.Body.Bytes(), &page); err != nil || res.Code != 200 {
		t.Fatalf("GET feed: %d %s", res.Code, res.Body.String())
	}
	got, resurfacing := []string{}, false
	for _, item := range page.Items {
		if item.Resurfaced {
			resurfacing = true
		} else if resurfacing {
			t.Fatalf("an unseen card came after a resurfaced one: %s", item.ItemID)
		}
		if item.Source == "resurf" {
			got = append(got, fmt.Sprintf("%s:%v", item.Title, item.Resurfaced))
		}
	}
	if strings.Join(got, ",") != "fresh:false,glanced:true,twice:true" {
		t.Fatalf("resurfaced feed: %v", got)
	}
	if !strings.Contains(res.Body.String(), `"resurfaced":true`) {
		t.Fatalf("a client is told which cards are resurfaced: %s", res.Body.String())
	}

	// A full page of unseen cards resurfaces nothing.
	page1, err := store.Feed(context.Background(), 1)
	if err != nil || len(page1) != 1 || page1[0].Resurfaced {
		t.Fatalf("limit 1: %v %v", page1, err)
	}
	call(t, tools, "feed_remove", map[string]any{"source": "resurf", "reason": "test"})
}

// The search box (Zach, voice memo 2026-10-24): every card he was shown,
// opened, saved or liked, dismissed and removed ones too; every word must
// match somewhere on the card, title matches first, then the most recently
// seen. Cards he never saw are not history.
func TestPostgresFeedSearchesEverythingHeWasShown(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "hist", "items": []map[string]any{
		{"title": "Rust compilers explained", "url": "https://example.com/hist/rust"},
		{"title": "Gardening", "body": "Why rust kills tomato compilers", "url": "https://example.com/hist/garden"},
		{"title": "Rust, never seen", "url": "https://example.com/hist/unseen"},
		{"title": "Hidden rust compilers", "url": "https://example.com/hist/hidden"},
		{"title": "100% literal", "url": "https://example.com/hist/pct"},
	}})
	id := func(name string) string { return "hist:https://example.com/hist/" + name }
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": []map[string]any{
		{"event_id": "hs1", "type": "impression", "item_id": id("rust"), "occurred_at": now.Add(-time.Hour), "dwell_ms": 400},
		{"event_id": "hs2", "type": "impression", "item_id": id("garden"), "occurred_at": now.Add(-time.Minute), "dwell_ms": 400},
		{"event_id": "hs3", "type": "impression", "item_id": id("hidden"), "occurred_at": now.Add(-2 * time.Hour), "dwell_ms": 400},
		{"event_id": "hs4", "type": "dismiss", "item_id": id("hidden"), "occurred_at": now.Add(-2 * time.Hour)},
		{"event_id": "hs5", "type": "save", "item_id": id("pct"), "occurred_at": now.Add(-3 * time.Hour)},
	}})
	if rec := httptest.NewRecorder(); func() bool {
		mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
		return rec.Code != 200
	}() {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}
	call(t, tools, "feed_remove", map[string]any{"item_id": id("rust"), "reason": "stale"})

	search := func(q string) []string {
		t.Helper()
		res := httptest.NewRecorder()
		mux.ServeHTTP(res, httptest.NewRequest("GET", APIPath+"/search?q="+url.QueryEscape(q), nil))
		var page searchResponse
		if err := json.Unmarshal(res.Body.Bytes(), &page); err != nil || res.Code != 200 {
			t.Fatalf("GET search %q: %d %s", q, res.Code, res.Body.String())
		}
		got := []string{}
		for _, item := range page.Items {
			if item.Source == "hist" {
				got = append(got, strings.TrimPrefix(item.ItemID, id("")))
			}
		}
		return got
	}
	if got := strings.Join(search("RUST compilers"), ","); got != "rust,hidden,garden" {
		t.Fatalf("title matches first, newest seen first, then body matches: %s", got)
	}
	if got := strings.Join(search(""), ","); got != "garden,rust,hidden,pct" {
		t.Fatalf("an empty query is the whole history, newest seen first: %s", got)
	}
	if got := strings.Join(search("100%"), ","); got != "pct" {
		t.Fatalf("%% is a literal: %s", got)
	}
	if got := search("tomato nowhere"); len(got) != 0 {
		t.Fatalf("every word must match: %v", got)
	}
	call(t, tools, "feed_remove", map[string]any{"source": "hist", "reason": "test"})
}

func TestPostgresPartialRank(t *testing.T) {
	store, _ := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "rank-test", "items": []map[string]any{
		{"key": "a", "title": "A"}, {"key": "b", "title": "B"}, {"key": "x", "title": "X", "score": 300},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'rank-test'"))
	call(t, tools, "feed_rank", map[string]any{"order": []string{"rank-test:a", "rank-test:b"}})
	items, err := store.Feed(context.Background(), 500)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, item := range items {
		if item.Source == "rank-test" {
			got = append(got, item.Title)
		}
	}
	if strings.Join(got, ",") != "A,B,X" {
		t.Fatalf("partial rank: %v", got)
	}
}

func TestPostgresRankWeights(t *testing.T) {
	// This harness shares a disposable schema across Go tests. Clear earlier
	// fixtures so the all-cards cases really cover every live card.
	store, _ := postgresStore(t)
	if _, err := store.DB.Exec(store.q("DELETE FROM @feed_items")); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name             string
		order            []string
		exact            map[string]float64
		removed, expired bool
		wantA, wantB     float64
		unknown          bool
	}{
		{name: "all cards", order: []string{"a", "b", "x"}, wantA: 3, wantB: 2},
		{name: "removed", order: []string{"a", "b"}, removed: true, wantA: 2, wantB: 1},
		{name: "expired", order: []string{"a", "b"}, expired: true, wantA: 2, wantB: 1},
		{name: "exact", exact: map[string]float64{"a": -5, "b": 7.5}, wantA: -5, wantB: 7.5},
		{name: "override", order: []string{"a", "b"}, exact: map[string]float64{"a": -5, "x": 0}, wantA: -5, wantB: 1},
		{name: "unknown rolls back", order: []string{"a", "missing"}, wantA: 0, wantB: 0, unknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, now := postgresStore(t)
			tools := Tools(store)
			call(t, tools, "feed_push", map[string]any{"source": "weights", "items": []map[string]any{
				{"key": "a", "title": "A"}, {"key": "b", "title": "B"}, {"key": "x", "title": "X", "score": 300},
			}})
			defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'weights'"))
			if tc.removed {
				call(t, tools, "feed_remove", map[string]any{"item_ids": []string{"weights:x"}})
			}
			if tc.expired {
				if _, err := store.DB.Exec(store.q("UPDATE @feed_items SET expires_at = $1 WHERE item_id = 'weights:x'"), now.Add(-time.Hour)); err != nil {
					t.Fatal(err)
				}
			}
			order := []string{}
			for _, id := range tc.order {
				order = append(order, "weights:"+id)
			}
			exact := map[string]float64{}
			for id, score := range tc.exact {
				exact["weights:"+id] = score
			}
			input := map[string]any{"order": order, "scores": exact, "reason": "rank regression"}
			if tc.unknown {
				if err := callErr(t, tools, "feed_rank", input); err == nil {
					t.Fatal("expected unknown id error")
				}
			} else {
				call(t, tools, "feed_rank", input)
			}
			for id, want := range map[string]float64{"a": tc.wantA, "b": tc.wantB} {
				var got float64
				if err := store.DB.QueryRow(store.q("SELECT score FROM @feed_items WHERE item_id = $1"), "weights:"+id).Scan(&got); err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("%s score = %v, want %v", id, got, want)
				}
			}
		})
	}
}

// Both view generations expose started_at. Counting visits must remain valid
// while the Go deployment is ahead of the warehouse view rebuild.
func TestPostgresFeedStatsCountSittings(t *testing.T) {
	store, now := postgresStore(t)
	expand := store.Expand
	for _, extra := range []string{"", ", 'first-session'::text AS sitting_id"} {
		t.Run(fmt.Sprintf("extra=%q", extra), func(t *testing.T) {
			store.Expand = func(q string) string {
				q = strings.ReplaceAll(q, "@marts_feed_sessions", fmt.Sprintf(
					"(SELECT '%s'::timestamptz AS started_at%s UNION ALL SELECT '%s'::timestamptz%s) sittings",
					now.Format(time.RFC3339), extra, now.Add(-48*time.Hour).Format(time.RFC3339), extra))
				return expand(q)
			}
			defer func() { store.Expand = expand }()
			// The source only filters card/event statistics; visits span sources.
			for _, source := range []string{"", "no-cards-for-this-source"} {
				stats, err := store.Stats(context.Background(), StatsQuery{Source: source, Since: now.Add(-24 * time.Hour)})
				if err != nil || stats.Sessions != 1 {
					t.Fatalf("source=%q: want one sitting starting in window, got %d: %v", source, stats.Sessions, err)
				}
			}
		})
	}
}

// The per-source block is what a feed job reads before each batch, so the
// window fields must follow --since while the all-time fields stay as they were.
func TestPostgresFeedStatsPerSourceHonorsTheWindow(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "window-stats", "items": []map[string]any{
		{"key": "recent", "title": "First seen inside the window"},
		{"key": "older", "title": "First seen before the window"},
	}})
	call(t, tools, "feed_push", map[string]any{"source": "window-stats-stale", "items": []map[string]any{
		{"key": "older", "title": "This source has had nothing new"},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source LIKE 'window-stats%'"))
	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	events := []map[string]any{
		{"event_id": "ws1", "type": "impression", "item_id": "window-stats:recent", "occurred_at": at(-time.Hour), "dwell_ms": 400},
		{"event_id": "ws2", "type": "impression", "item_id": "window-stats:older", "occurred_at": at(-48 * time.Hour), "dwell_ms": 400},
		{"event_id": "ws3", "type": "open", "item_id": "window-stats:older", "occurred_at": at(-48 * time.Hour)},
		// Touching an older card again does not bring it into the window.
		{"event_id": "ws4", "type": "open", "item_id": "window-stats:older", "occurred_at": at(-time.Hour)},
		{"event_id": "ws5", "type": "impression", "item_id": "window-stats-stale:older", "occurred_at": at(-48 * time.Hour), "dwell_ms": 400},
	}
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": events})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}

	var recentScore float64
	if err := store.DB.QueryRow(store.q("SELECT engagement_score FROM @marts_feed_item_engagement WHERE item_id = 'window-stats:recent'")).Scan(&recentScore); err != nil {
		t.Fatal(err)
	}

	stats, err := store.Stats(context.Background(), StatsQuery{Source: "window-stats", Since: now.Add(-24 * time.Hour)})
	if err != nil || len(stats.Sources) != 1 {
		t.Fatalf("stats: %+v, %v", stats.Sources, err)
	}
	got := stats.Sources[0]
	if got.WindowItemsSeen != 1 || got.WindowItemsOpened != 0 || got.WindowItemsEngaged != 0 {
		t.Fatalf("window counts = seen %d opened %d engaged %d, want 1 0 0", got.WindowItemsSeen, got.WindowItemsOpened, got.WindowItemsEngaged)
	}
	if got.WindowAvgScore == nil || *got.WindowAvgScore != recentScore {
		t.Fatalf("window average = %v, want the in-window card's %v", got.WindowAvgScore, recentScore)
	}
	if got.Items != 2 || got.ItemsSeen != 2 || got.ItemsOpened != 1 || got.AvgScore == nil || *got.AvgScore == recentScore {
		t.Fatalf("all-time fields moved with the window: %+v", got)
	}

	// A source with nothing new stays listed, with no average rather than a zero.
	stale, err := store.Stats(context.Background(), StatsQuery{Source: "window-stats-stale", Since: now.Add(-24 * time.Hour)})
	if err != nil || len(stale.Sources) != 1 {
		t.Fatalf("stale stats: %+v, %v", stale.Sources, err)
	}
	if s := stale.Sources[0]; s.WindowItemsSeen != 0 || s.WindowAvgScore != nil || s.ItemsSeen != 1 || s.AvgScore == nil {
		t.Fatalf("stale source: %+v", s)
	}
}

// A share is half a story: what Zach wrote when he sent the card on is in
// his own mail or Slack minutes later. Stats pairs each share with the first
// self email or Slack message within five minutes whose text carries the
// card's title, and leaves the message null when nothing matches.
func TestPostgresFeedStatsShowWhatHeWroteWithAShare(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "share-stats", "items": []map[string]any{
		{"key": "contest", "title": "A student game-dev contest ends with a ceremony in the capital"},
		{"key": "quiet", "title": "Nobody wrote anything about this card at all"},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'share-stats'"))
	defer store.DB.Exec(store.q("DELETE FROM @timeline_events WHERE adapter IN ('gmail_email', 'slack_message') AND event_id LIKE 'share-stats-%'"))
	at := func(d time.Duration) time.Time { return now.Add(d) }
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": []map[string]any{
		{"event_id": "ss1", "type": "share", "item_id": "share-stats:contest", "occurred_at": at(-2 * time.Hour).Format(time.RFC3339Nano)},
		{"event_id": "ss2", "type": "share", "item_id": "share-stats:quiet", "occurred_at": at(-time.Hour).Format(time.RFC3339Nano)},
	}})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}
	long := "Worth a look for outreach: a student game-dev contest ends with a ceremony in the capital. " + strings.Repeat("More words. ", 30)
	for _, e := range []struct {
		adapter, id, priority, snippet string
		at                             time.Time
	}{
		// An unrelated self email a minute after the share is not the message.
		{"gmail_email", "share-stats-unrelated", "self", "Lunch on Thursday?", at(-2*time.Hour + time.Minute)},
		{"gmail_email", "share-stats-match", "self", long, at(-2*time.Hour + 2*time.Minute)},
		// Someone else's mail quoting the title is not what he wrote.
		{"gmail_email", "share-stats-direct", "direct", long, at(-2*time.Hour + 30*time.Second)},
		// Past five minutes it is a different conversation.
		{"slack_message", "share-stats-late", "self", "Nobody wrote anything about this card at all", at(-time.Hour + 6*time.Minute)},
	} {
		// The priority is a literal so it coerces to the enum like the adapters' SQL.
		if _, err := store.DB.Exec(store.q(fmt.Sprintf(`INSERT INTO @timeline_events (adapter, event_id, source, priority, occurred_at, snippet)
			VALUES ($1, $2, 'test', '%s', $3, $4)`, e.priority)), e.adapter, e.id, e.at, e.snippet); err != nil {
			t.Fatal(err)
		}
	}

	stats, err := store.Stats(context.Background(), StatsQuery{Source: "share-stats", Since: now.Add(-24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.Shares) != 2 {
		t.Fatalf("shares: %+v", stats.Shares)
	}
	byItem := map[string]Share{}
	for _, s := range stats.Shares {
		byItem[s.ItemID] = s
	}
	contest := byItem["share-stats:contest"]
	if contest.Message == nil || contest.Message.Adapter != "gmail_email" || contest.Message.EventID != "share-stats-match" {
		t.Fatalf("contest share: %+v", contest)
	}
	if got := []rune(contest.Message.Snippet); len(got) != 200 || string(got) != string([]rune(long)[:200]) {
		t.Fatalf("snippet is the first 200 characters: %q", contest.Message.Snippet)
	}
	if !contest.SharedAt.Equal(at(-2*time.Hour)) || contest.Title == "" {
		t.Fatalf("contest share: %+v", contest)
	}
	if quiet := byItem["share-stats:quiet"]; quiet.Message != nil {
		t.Fatalf("a share with no message has none: %+v", quiet.Message)
	}
}

// The curation rules cap sections by how often they are opened; --by taste
// gives that per label in one call, with labels differing only by case,
// surrounding spaces or a trailing colon counted as one section.
func TestPostgresFeedStatsByTaste(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	card := func(key, taste string) map[string]any {
		return map[string]any{"key": key, "title": key, "metadata": map[string]any{"taste": taste}}
	}
	call(t, tools, "feed_push", map[string]any{"source": "taste-stats", "items": []map[string]any{
		card("edu-1", "Education and youth"),
		card("edu-2", "Education and youth:"),
		card("edu-3", " education and youth "),
		card("edu-unseen", "Education and youth"),
		card("sci-1", "Science"),
		card("sci-old", "Science"),
		card("sci-unseen", "Science:"),
		card("sci-removed", "Science"),
		{"key": "plain", "title": "plain"},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'taste-stats'"))
	call(t, tools, "feed_remove", map[string]any{"item_ids": []string{"taste-stats:sci-removed"}})
	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	events := []map[string]any{}
	for i, key := range []string{"edu-1", "edu-2", "edu-3", "sci-1", "plain"} {
		events = append(events, map[string]any{"event_id": fmt.Sprintf("ts-i%d", i), "type": "impression", "item_id": "taste-stats:" + key, "occurred_at": at(-time.Hour), "dwell_ms": 400})
	}
	events = append(events,
		map[string]any{"event_id": "ts-o1", "type": "open", "item_id": "taste-stats:edu-1", "occurred_at": at(-time.Hour)},
		// Seen before the window: not this window's section result.
		map[string]any{"event_id": "ts-old", "type": "impression", "item_id": "taste-stats:sci-old", "occurred_at": at(-48 * time.Hour), "dwell_ms": 400},
		map[string]any{"event_id": "ts-o2", "type": "open", "item_id": "taste-stats:sci-old", "occurred_at": at(-48 * time.Hour)},
	)
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": events})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}
	var eduAvg float64
	if err := store.DB.QueryRow(store.q(`SELECT round(avg(engagement_score)::numeric, 2)::float8 FROM @marts_feed_item_engagement
		WHERE item_id IN ('taste-stats:edu-1', 'taste-stats:edu-2', 'taste-stats:edu-3')`)).Scan(&eduAvg); err != nil {
		t.Fatal(err)
	}

	stats, err := store.Stats(context.Background(), StatsQuery{Source: "taste-stats", Since: now.Add(-24 * time.Hour), By: "taste"})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]TasteStats{}
	for _, row := range stats.ByTaste {
		got[row.Taste] = row
	}
	if len(stats.ByTaste) != 3 {
		t.Fatalf("want Education and youth, Science and the unlabelled cards: %+v", stats.ByTaste)
	}
	edu, ok := got["Education and youth"]
	if !ok || edu.ItemsSeen != 3 || edu.ItemsOpened != 1 || edu.LiveUnseen != 1 || edu.AvgScore == nil || *edu.AvgScore != eduAvg ||
		edu.OpenShare == nil || *edu.OpenShare != 0.33 {
		t.Fatalf("education: %+v (avg want %v)", edu, eduAvg)
	}
	sci, ok := got["Science"]
	if !ok || sci.ItemsSeen != 1 || sci.ItemsOpened != 0 || sci.LiveUnseen != 1 || sci.OpenShare == nil || *sci.OpenShare != 0 {
		t.Fatalf("science: %+v", sci)
	}
	if plain, ok := got[""]; !ok || plain.ItemsSeen != 1 {
		t.Fatalf("unlabelled: %+v", stats.ByTaste)
	}

	// Without --by the breakdown is not computed.
	plain, err := store.Stats(context.Background(), StatsQuery{Source: "taste-stats", Since: now.Add(-24 * time.Hour)})
	if err != nil || plain.ByTaste != nil {
		t.Fatalf("by taste without asking: %+v %v", plain.ByTaste, err)
	}
	// An unknown --by is the caller's mistake, so the tool reports invalid input.
	if _, err := store.Stats(context.Background(), StatsQuery{By: "colour"}); err == nil {
		t.Fatal("an unknown --by must fail")
	} else if _, ok := err.(*ValidationError); !ok {
		t.Fatalf("an unknown --by is a ValidationError, got %T: %v", err, err)
	}
}

// --by tag breaks down performance and live unseen stock per normalized tag
// (lowercased, spaces and hyphens treated alike, no stemming), keeping tags
// with at least 3 seen in the window or at least 3 live unseen.
func TestPostgresFeedStatsByTag(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	card := func(key string, tags []string, extra ...func(map[string]any)) map[string]any {
		m := map[string]any{"key": key, "title": key, "tags": tags}
		for _, fn := range extra {
			fn(m)
		}
		return m
	}
	expired := func(m map[string]any) { m["expires_at"] = now.Add(-time.Hour).Format(time.RFC3339) }
	call(t, tools, "feed_push", map[string]any{"source": "tag-stats", "items": []map[string]any{
		// Three seen cards under Games / games (one carries both spellings and must count once).
		card("g1", []string{"Games", "games"}),
		card("g2", []string{"games"}),
		card("g3", []string{"  Games  "}),
		// Live unseen, removed, and expired cards for games.
		card("g-unseen", []string{"GAMES"}),
		card("g-removed", []string{"games"}),
		card("g-expired", []string{"games"}, expired),
		// Seen before the window: not counted in this window.
		card("g-old", []string{"games"}),
		// Spaces and hyphens normalize to the same tag (3 live unseen, 0 seen).
		card("vg1", []string{"Video games"}),
		card("vg2", []string{"video-games"}),
		card("vg3", []string{"video  - games"}),
		// Below threshold: 2 seen and 2 live unseen must be excluded.
		card("rare1", []string{"rare"}),
		card("rare2", []string{"rare"}),
		card("rare3", []string{"rare"}),
		card("rare4", []string{"rare"}),
	}})
	call(t, tools, "feed_push", map[string]any{"source": "tag-stats-other", "items": []map[string]any{
		card("o1", []string{"games"}),
		card("o2", []string{"games"}),
		card("o3", []string{"games"}),
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source LIKE 'tag-stats%'"))
	call(t, tools, "feed_remove", map[string]any{"item_ids": []string{"tag-stats:g-removed"}})

	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	events := []map[string]any{}
	for i, key := range []string{"g1", "g2", "g3", "rare1", "rare2"} {
		events = append(events, map[string]any{"event_id": fmt.Sprintf("tg-i%d", i), "type": "impression", "item_id": "tag-stats:" + key, "occurred_at": at(-time.Hour), "dwell_ms": 400})
	}
	events = append(events,
		map[string]any{"event_id": "tg-o1", "type": "open", "item_id": "tag-stats:g1", "occurred_at": at(-time.Hour)},
		map[string]any{"event_id": "tg-old", "type": "impression", "item_id": "tag-stats:g-old", "occurred_at": at(-48 * time.Hour), "dwell_ms": 400},
		map[string]any{"event_id": "tg-old-o", "type": "open", "item_id": "tag-stats:g-old", "occurred_at": at(-48 * time.Hour)},
	)
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": events})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}

	var gamesAvg float64
	if err := store.DB.QueryRow(store.q(`SELECT round(avg(engagement_score)::numeric, 2)::float8 FROM @marts_feed_item_engagement
		WHERE item_id IN ('tag-stats:g1', 'tag-stats:g2', 'tag-stats:g3')`)).Scan(&gamesAvg); err != nil {
		t.Fatal(err)
	}

	stats, err := store.Stats(context.Background(), StatsQuery{Source: "tag-stats", Since: now.Add(-24 * time.Hour), By: "tag"})
	if err != nil {
		t.Fatal(err)
	}
	if len(stats.ByTag) != 2 {
		t.Fatalf("want games and video-games only, got %+v", stats.ByTag)
	}
	got := map[string]TagStats{}
	for _, row := range stats.ByTag {
		got[row.Tag] = row
	}
	games, ok := got["games"]
	if !ok || games.ItemsSeen != 3 || games.ItemsOpened != 1 || games.LiveUnseen != 1 ||
		games.AvgScore == nil || *games.AvgScore != gamesAvg || games.OpenShare == nil || *games.OpenShare != 0.33 {
		t.Fatalf("games: %+v (avg want %v)", games, gamesAvg)
	}
	vg, ok := got["video-games"]
	if !ok || vg.ItemsSeen != 0 || vg.ItemsOpened != 0 || vg.LiveUnseen != 3 || vg.OpenShare != nil || vg.AvgScore != nil {
		t.Fatalf("video-games: %+v", vg)
	}

	// Without --by the tag breakdown is not computed.
	plain, err := store.Stats(context.Background(), StatsQuery{Source: "tag-stats", Since: now.Add(-24 * time.Hour)})
	if err != nil || plain.ByTag != nil {
		t.Fatalf("by_tag without asking: %+v %v", plain.ByTag, err)
	}
}

// Creating a card attaches its subject stock (metadata.taste section 14d open
// share + each normalized tag's 21d open share and live unseen count in the
// same source, excluding the cards created by this push) and flags >=5 unseen
// with <5% opened; updates return no stock.
func TestPostgresFeedPushStockNote(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	seed := []map[string]any{
		// 5 existing live unseen cards tagged games in stock-test (2 also in the section).
		{"key": "u1", "title": "u1", "tags": []string{"games"}, "metadata": map[string]any{"taste": "Internet and creator culture"}},
		{"key": "u2", "title": "u2", "tags": []string{"Games"}, "metadata": map[string]any{"taste": "Internet and creator culture:"}},
		{"key": "u3", "title": "u3", "tags": []string{"games"}},
		{"key": "u4", "title": "u4", "tags": []string{"games"}},
		{"key": "u5", "title": "u5", "tags": []string{"games"}},
		// Removed card must not count toward live unseen.
		{"key": "u-rem", "title": "u-rem", "tags": []string{"games"}},
		// 2 seen cards in 14d for the section (1 opened -> 50%), and 25 seen
		// cards in 21d for games (1 opened -> 4%, below 5%).
		{"key": "sec-s1", "title": "sec-s1", "metadata": map[string]any{"taste": "Internet and creator culture"}},
		{"key": "sec-s2", "title": "sec-s2", "metadata": map[string]any{"taste": "Internet and creator culture"}},
	}
	for i := range 25 {
		seed = append(seed,
			map[string]any{"key": fmt.Sprintf("gs-%d", i), "title": fmt.Sprintf("gs-%d", i), "tags": []string{"games"}},
			// 25 seen / 0 opened for batch-tag (0% open share, 0 live unseen waiting).
			map[string]any{"key": fmt.Sprintf("bt-%d", i), "title": fmt.Sprintf("bt-%d", i), "tags": []string{"batch-tag"}},
		)
	}
	call(t, tools, "feed_push", map[string]any{"source": "stock-test", "items": seed})
	// Cards in another source must not pollute stock-test counts.
	call(t, tools, "feed_push", map[string]any{"source": "stock-other", "items": []map[string]any{
		{"key": "o1", "title": "o1", "tags": []string{"games"}},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source LIKE 'stock-%'"))
	call(t, tools, "feed_remove", map[string]any{"item_ids": []string{"stock-test:u-rem"}})

	at := func(d time.Duration) string { return now.Add(d).Format(time.RFC3339Nano) }
	events := []map[string]any{
		{"event_id": "st-sec1", "type": "impression", "item_id": "stock-test:sec-s1", "occurred_at": at(-2 * 24 * time.Hour), "dwell_ms": 400},
		{"event_id": "st-sec1-o", "type": "open", "item_id": "stock-test:sec-s1", "occurred_at": at(-2 * 24 * time.Hour)},
		{"event_id": "st-sec2", "type": "impression", "item_id": "stock-test:sec-s2", "occurred_at": at(-2 * 24 * time.Hour), "dwell_ms": 400},
	}
	for i := range 25 {
		events = append(events,
			map[string]any{
				"event_id": fmt.Sprintf("st-gs-%d", i), "type": "impression",
				"item_id": fmt.Sprintf("stock-test:gs-%d", i), "occurred_at": at(-10 * 24 * time.Hour), "dwell_ms": 400,
			},
			map[string]any{
				"event_id": fmt.Sprintf("st-bt-%d", i), "type": "impression",
				"item_id": fmt.Sprintf("stock-test:bt-%d", i), "occurred_at": at(-10 * 24 * time.Hour), "dwell_ms": 400,
			},
		)
	}
	events = append(events, map[string]any{
		"event_id": "st-gs-0-o", "type": "open", "item_id": "stock-test:gs-0", "occurred_at": at(-10 * 24 * time.Hour),
	})
	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	raw, _ := json.Marshal(map[string]any{"events": events})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(raw)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}

	// Push a 6th card tagged games while 5 live unseen cards already wait: must
	// report games=5 (not 6), section=2 (not 3), and steam=0 (not 1).
	var created pushOutput
	rawOut, _ := json.Marshal(call(t, tools, "feed_push", map[string]any{"source": "stock-test", "items": []map[string]any{{
		"key":      "new-1",
		"title":    "New game pick",
		"tags":     []string{"Games", "steam"},
		"metadata": map[string]any{"taste": "internet and creator culture"},
	}}}))
	if err := json.Unmarshal(rawOut, &created); err != nil {
		t.Fatal(err)
	}
	if len(created.Items) != 1 || created.Items[0].Status != "created" || created.Items[0].Stock == nil {
		t.Fatalf("created push result: %s", rawOut)
	}
	stock := created.Items[0].Stock
	if stock.Section == nil || stock.Section.Name != "Internet and creator culture" ||
		stock.Section.LiveUnseen != 2 || stock.Section.WindowDays != 14 ||
		stock.Section.OpenShare == nil || *stock.Section.OpenShare != 0.5 || stock.Section.Warning {
		t.Fatalf("section stock: %+v", stock.Section)
	}
	if len(stock.Tags) != 2 {
		t.Fatalf("tag stock: %+v", stock.Tags)
	}
	if g := stock.Tags[0]; g.Name != "games" || g.LiveUnseen != 5 || g.WindowDays != 21 ||
		g.OpenShare == nil || *g.OpenShare != 0.04 || !g.Warning {
		t.Fatalf("games stock: %+v", g)
	}
	if st := stock.Tags[1]; st.Name != "steam" || st.LiveUnseen != 0 || st.WindowDays != 21 ||
		st.OpenShare != nil || st.Warning {
		t.Fatalf("steam stock: %+v", st)
	}

	// A batch of 5 new cards pushed into an empty subject (0 waiting, 0% open
	// share) must not count itself or reach '!' on its own.
	batchItems := make([]map[string]any, 5)
	for i := range 5 {
		batchItems[i] = map[string]any{
			"key":   fmt.Sprintf("batch-%d", i),
			"title": fmt.Sprintf("Batch card %d", i),
			"tags":  []string{"batch-tag"},
		}
	}
	var batchOut pushOutput
	rawBatch, _ := json.Marshal(call(t, tools, "feed_push", map[string]any{"source": "stock-test", "items": batchItems}))
	if err := json.Unmarshal(rawBatch, &batchOut); err != nil {
		t.Fatal(err)
	}
	if len(batchOut.Items) != 5 {
		t.Fatalf("batch items: %s", rawBatch)
	}
	for i, item := range batchOut.Items {
		if item.Status != "created" || item.Stock == nil || len(item.Stock.Tags) != 1 {
			t.Fatalf("batch[%d]: %+v", i, item)
		}
		bt := item.Stock.Tags[0]
		if bt.Name != "batch-tag" || bt.LiveUnseen != 0 || bt.OpenShare == nil || *bt.OpenShare != 0 || bt.Warning {
			t.Fatalf("batch[%d] tag stock must exclude the batch itself and not warn: %+v", i, bt)
		}
	}

	// Updating an existing card returns no stock.
	var updated pushOutput
	rawUpd, _ := json.Marshal(call(t, tools, "feed_push", map[string]any{"source": "stock-test", "items": []map[string]any{{
		"key":      "new-1",
		"title":    "Updated game pick",
		"tags":     []string{"Games", "steam"},
		"metadata": map[string]any{"taste": "internet and creator culture"},
	}}}))
	if err := json.Unmarshal(rawUpd, &updated); err != nil {
		t.Fatal(err)
	}
	if len(updated.Items) != 1 || updated.Items[0].Status != "updated" || updated.Items[0].Stock != nil {
		t.Fatalf("updated push must return no stock: %s", rawUpd)
	}
}

// The stock note is read after the push commits, so a failed stock read must
// not turn a stored push into an error the agent would retry: the cards are
// returned as created, without stock.
func TestPostgresFeedPushSucceedsWhenTheStockReadFails(t *testing.T) {
	store, _ := postgresStore(t)
	expand := store.Expand
	store.Expand = func(q string) string {
		return expand(strings.ReplaceAll(q, "@marts_feed_item_engagement", "pg_catalog.no_such_relation"))
	}
	defer store.DB.Exec(expand("DELETE FROM @feed_items WHERE source = 'stock-fail'"))
	results, err := store.Push(context.Background(), []normalized{{
		ItemID: "stock-fail:a", Source: "stock-fail", Key: "a", Title: "a", Tags: []string{"games"},
	}}, Mutation{})
	if err != nil {
		t.Fatalf("push must succeed when only the stock note fails: %v", err)
	}
	if len(results) != 1 || results[0].Status != "created" || results[0].Stock != nil {
		t.Fatalf("results: %+v", results)
	}
	var n int
	if err := store.DB.QueryRow(expand("SELECT count(*) FROM @feed_items WHERE item_id = 'stock-fail:a'")).Scan(&n); err != nil || n != 1 {
		t.Fatalf("stored cards = %d, err = %v", n, err)
	}
}

// GET /api/feed returns unseen_count, the true total of live unseen items
// independent of the page limit.
func TestPostgresFeedAPIUnseenCount(t *testing.T) {
	store, now := postgresStore(t)
	tools := Tools(store)
	call(t, tools, "feed_push", map[string]any{"source": "unseen-count", "items": []map[string]any{
		{"key": "a", "title": "a"},
		{"key": "b", "title": "b"},
		{"key": "c", "title": "c"},
		{"key": "rem", "title": "rem"},
		{"key": "exp", "title": "exp", "expires_at": now.Add(-time.Hour).Format(time.RFC3339)},
		{"key": "seen", "title": "seen"},
	}})
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'unseen-count'"))
	call(t, tools, "feed_remove", map[string]any{"item_ids": []string{"unseen-count:rem"}})

	mux := http.NewServeMux()
	(&handler{store: store, logger: discardLogger()}).register(mux, func(h http.Handler) http.Handler { return h })
	evBody, _ := json.Marshal(map[string]any{"events": []map[string]any{
		{"event_id": "uc-seen", "type": "impression", "item_id": "unseen-count:seen", "occurred_at": now.Add(-time.Minute).Format(time.RFC3339Nano), "dwell_ms": 500},
	}})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("POST", APIPath+"/events", bytes.NewReader(evBody)))
	if rec.Code != 200 {
		t.Fatalf("POST events: %d %s", rec.Code, rec.Body.String())
	}

	// Count baseline unseen in the DB (other tests clean up, so expect >=3), then check limit=1 matches Store.UnseenCount.
	want, err := store.UnseenCount(context.Background())
	if err != nil || want < 3 {
		t.Fatalf("UnseenCount = %d, err = %v", want, err)
	}
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest("GET", APIPath+"?limit=1", nil))
	if rec.Code != 200 {
		t.Fatalf("GET /api/feed: %d %s", rec.Code, rec.Body.String())
	}
	var resp feedResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if len(resp.Items) != 1 || resp.UnseenCount != want {
		t.Fatalf("items=%d unseen_count=%d, want 1 and %d", len(resp.Items), resp.UnseenCount, want)
	}
}

// Stats names what the phone ran at its newest sitting, so a stranded phone (an
// old update under an old runtime) shows the day it happens. The emulator and
// the web page are not the phone, even when they opened the Feed later.
func TestPostgresFeedStatsNamesThePhonesUpdateAndRuntime(t *testing.T) {
	store, now := postgresStore(t)
	ctx := context.Background()
	start := func(id string, at time.Duration, meta map[string]any) Event {
		return Event{EventID: id, Type: "session_start", SessionID: id, OccurredAt: now.Add(at), Metadata: meta}
	}
	phone := map[string]any{"update_id": "01a2169f-1199-78c5-8264-49f44a526533", "channel": "preview",
		"runtime_version": "334fac3b1bc811654debffce6ec0ea6d42239c6d"}
	if _, _, err := store.RecordEvents(ctx, []Event{start("pa-old", 5*time.Minute, map[string]any{"update_id": "embedded"})}, "pixel", "Pixel Test"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordEvents(ctx, []Event{start("pa-phone", 10*time.Minute, phone)}, "pixel", "Pixel Test"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordEvents(ctx, []Event{start("pa-emu", 20*time.Minute, map[string]any{"update_id": "x"})}, "android-emulator", "sdk_gphone64_x86_64"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.RecordEvents(ctx, []Event{start("pa-web", 30*time.Minute, map[string]any{"update_id": "web", "channel": "web"})}, "browser", "Chrome"); err != nil {
		t.Fatal(err)
	}
	defer store.DB.Exec(store.q("DELETE FROM @feed_events WHERE event_id LIKE 'pa-%'"))

	stats, err := store.Stats(ctx, StatsQuery{Since: now.Add(-24 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	got := stats.PhoneApp
	if got == nil || got.Device != "Pixel Test" || got.UpdateID != phone["update_id"] || got.Channel != "preview" ||
		got.RuntimeVersion != phone["runtime_version"] || !got.SeenAt.Equal(now.Add(10*time.Minute)) {
		t.Fatalf("phone app: %+v", got)
	}
	published := time.Date(2026, 11, 26, 6, 50, 53, 209_000_000, time.UTC)
	if got.UpdatePublishedAt == nil || !got.UpdatePublishedAt.Equal(published) || got.UpdateAgeDays == nil ||
		*got.UpdateAgeDays != now.Sub(published).Hours()/24 {
		t.Fatalf("publish time and age: %v %v", got.UpdatePublishedAt, got.UpdateAgeDays)
	}
}

// A pushed card's article is checked as it lands (one card in 40 cached for
// offline reading returned 422 "the page answered HTTP 403" and nothing said
// so until the phone tried it): a created card, or one whose url changed,
// carries reader.
func TestPostgresFeedPushChecksEachNewArticle(t *testing.T) {
	store, _ := postgresStore(t)
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'reader-test'"))
	tools := Tools(store)
	var mu sync.Mutex
	var asked []string
	store.ReadArticle = func(_ context.Context, u string) (*Article, error) {
		mu.Lock()
		asked = append(asked, u)
		mu.Unlock()
		switch u {
		case "https://example.com/forbidden":
			return nil, fmt.Errorf("the page answered HTTP 403")
		case "https://example.com/app":
			return nil, ErrNotArticle
		}
		return &Article{URL: u, Words: 1520}, nil
	}
	store.ResolveX = nil
	readers := func(out map[string]any) map[string]any {
		got := map[string]any{}
		for _, raw := range out["items"].([]any) {
			item := raw.(map[string]any)
			got[item["item_id"].(string)] = item["reader"]
		}
		return got
	}
	out := call(t, tools, "feed_push", map[string]any{"source": "reader-test", "items": []map[string]any{
		{"key": "article", "url": "https://example.com/article"},
		{"key": "forbidden", "url": "https://example.com/forbidden"},
		{"key": "app", "url": "https://example.com/app"},
		{"key": "x", "url": "https://x.com/someone/status/123456789"},
		{"key": "video", "url": "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
		{"key": "clip", "url": "https://example.com/clip", "media": []map[string]any{{"type": "video", "url": "https://example.com/v.mp4"}}},
		{"key": "note", "title": "no url"},
	}})
	got := readers(out)
	want := map[string]any{
		"reader-test:article":   "ok (1520 words)",
		"reader-test:forbidden": "the page answered HTTP 403",
		"reader-test:app":       "no readable article on this page",
		"reader-test:x":         nil,
		"reader-test:video":     nil,
		"reader-test:clip":      nil,
		"reader-test:note":      nil,
	}
	for id, w := range want {
		if got[id] != w {
			t.Errorf("%s reader = %v, want %v", id, got[id], w)
		}
	}
	if len(asked) != 3 {
		t.Fatalf("asked %v; X posts, videos and cards with no url must not be read", asked)
	}

	// An update that keeps the url is not read again; one that changes it is.
	asked = nil
	out = call(t, tools, "feed_push", map[string]any{"source": "reader-test", "items": []map[string]any{
		{"key": "article", "url": "https://example.com/article", "title": "retitled"},
		{"key": "forbidden", "url": "https://example.com/moved"},
	}})
	got = readers(out)
	if got["reader-test:article"] != nil || got["reader-test:forbidden"] != "ok (1520 words)" {
		t.Fatalf("update readers: %v", got)
	}
	if len(asked) != 1 || asked[0] != "https://example.com/moved" {
		t.Fatalf("asked %v; only the moved url must be read", asked)
	}
	for _, raw := range out["items"].([]any) {
		if item := raw.(map[string]any); item["status"] != "updated" {
			t.Fatalf("status: %v", out)
		}
	}
}

// A store with no reader (the module's tests, or an app built without one)
// pushes as before, with no reader field.
func TestPostgresFeedPushWithoutAReaderLeavesReaderOut(t *testing.T) {
	store, _ := postgresStore(t)
	defer store.DB.Exec(store.q("DELETE FROM @feed_items WHERE source = 'reader-none'"))
	store.ReadArticle = nil
	out := call(t, Tools(store), "feed_push", map[string]any{"source": "reader-none", "items": []map[string]any{{"url": "https://example.com/a"}}})
	if _, has := out["items"].([]any)[0].(map[string]any)["reader"]; has {
		t.Fatalf("reader without a reader: %v", out)
	}
}
