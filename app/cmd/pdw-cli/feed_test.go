package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
)

func feedStub(t *testing.T, response string) *stubServer {
	t.Helper()
	return newStubServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, `{"data":`+response+`}`)
	})
}

func TestFeedPushFromFlagsCallsFeedPush(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"created":1,"updated":0,"items":[{"item_id":"hn:https://x.test/1","status":"created"}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "push", "--source", "hn", "--title", "Hi", "--url", "https://x.test/1",
		"--tag", "ai,news", "--tag", "go", "--score", "2.5", "--expires", "7d",
		"--link", "Paper|https://arxiv.org/abs/1", "--link", "https://news.ycombinator.com/item?id=2")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if srv.lastPath != "/api/tools/feed_push" {
		t.Fatalf("path %s", srv.lastPath)
	}
	var body struct {
		Source string           `json:"source"`
		Items  []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(srv.lastBody, &body); err != nil {
		t.Fatal(err)
	}
	item := body.Items[0]
	if body.Source != "hn" || item["title"] != "Hi" || item["score"] != 2.5 || item["expires_at"] != "7d" ||
		len(item["tags"].([]any)) != 3 {
		t.Fatalf("body: %s", srv.lastBody)
	}
	links := item["links"].([]any)
	if len(links) != 2 || links[0].(map[string]any)["title"] != "Paper" ||
		links[0].(map[string]any)["url"] != "https://arxiv.org/abs/1" ||
		links[1].(map[string]any)["url"] != "https://news.ycombinator.com/item?id=2" {
		t.Fatalf("links: %s", srv.lastBody)
	}
	if _, sent := item["body"]; sent {
		t.Fatalf("an unset flag must not be sent: %s", srv.lastBody)
	}
	if !strings.Contains(out, "created 1, updated 0") || !strings.Contains(out, "hn:https://x.test/1") {
		t.Fatalf("out: %s", out)
	}
}

func TestFeedPushReadsEveryJSONShapeFromStdin(t *testing.T) {
	t.Parallel()
	for name, stdin := range map[string]string{
		"array":    `[{"title":"a"},{"title":"b"}]`,
		"envelope": `{"source":"muse","items":[{"title":"a"},{"title":"b"}]}`,
		"lines":    "{\"title\":\"a\"}\n{\"title\":\"b\"}\n",
	} {
		srv := feedStub(t, `{"created":2,"updated":0,"items":[]}`)
		_, stderr, code := runCLI(t, srv.URL, stdin, "feed", "push", "--source", "muse")
		if code != 0 {
			t.Fatalf("%s: code=%d stderr=%s", name, code, stderr)
		}
		var body struct {
			Source string            `json:"source"`
			Items  []json.RawMessage `json:"items"`
		}
		_ = json.Unmarshal(srv.lastBody, &body)
		if body.Source != "muse" || len(body.Items) != 2 {
			t.Fatalf("%s: %s", name, srv.lastBody)
		}
	}
	srv := feedStub(t, `{}`)
	_, stderr, code := runCLI(t, srv.URL, `{"title":"one"}`, "feed", "push", "--source", "x")
	if code != 0 || !strings.Contains(string(srv.lastBody), `"items":[{"title":"one"}]`) {
		t.Fatalf("single object: code=%d %s %s", code, stderr, srv.lastBody)
	}
}

func TestFeedSubcommandsMapToTheirTools(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		args []string
		tool string
		want string
	}{
		{[]string{"list", "--source", "hn", "-n", "5"}, "feed_list", `"limit":5`},
		{[]string{"update", "hn:1", "--score", "3"}, "feed_update", `"item_ids":["hn:1"]`},
		{[]string{"edit", "--source", "hn", "--clear", "image_url,tags", "--reason", "broken"}, "feed_update", `"clear":["image_url","tags"],"reason":"broken","source":"hn"`},
		{[]string{"update", "hn:1", "--title", "", "--metadata", `{"a":1}`}, "feed_update", `"metadata":{"a":1},"title":""`},
		{[]string{"add", "--source", "x", "--title", "t"}, "feed_push", `"source":"x"`},
		{[]string{"get", "hn:1", "--version", "2"}, "feed_get", `"version":2`},
		{[]string{"delete", "hn:1"}, "feed_remove", `"item_ids":["hn:1"]`},
		{[]string{"restore", "hn:1", "--version", "3"}, "feed_restore", `"version":3`},
		{[]string{"restore", "--source", "hn"}, "feed_restore", `"source":"hn"`},
		{[]string{"history", "hn:1", "--full"}, "feed_history", `"snapshots":true`},
		{[]string{"history", "--source", "hn", "-n", "5"}, "feed_history", `"limit":5`},
		{[]string{"remove", "hn:1", "hn:2", "--reason", "stale"}, "feed_remove", `"item_ids":["hn:1","hn:2"]`},
		{[]string{"rank", "hn:2", "hn:1"}, "feed_rank", `"order":["hn:2","hn:1"]`},
		{[]string{"rank", "--score", "hn:1=0.5"}, "feed_rank", `"scores":{"hn:1":0.5}`},
		{[]string{"stats", "--since", "7d"}, "feed_stats", `"since":"7d"`},
		{[]string{"save", "hn:1", "--reason", "Zach asked"}, "feed_save", `"item_ids":["hn:1"],"reason":"Zach asked","unsave":false`},
		{[]string{"unsave", "hn:1"}, "feed_save", `"unsave":true`},
		{[]string{"list", "--view", "saved"}, "feed_list", `"view":"saved"`},
		{[]string{"list", "--all", "--url", "https://a.example/x?b=1,2", "--url", "https://b.example"}, "feed_list", `"urls":["https://a.example/x?b=1,2","https://b.example"]`},
		{[]string{"events", "--type", "like,open", "--item", "hn:1"}, "feed_events", `"types":["like","open"]`},
	} {
		srv := feedStub(t, `{}`)
		_, stderr, code := runCLI(t, srv.URL, "", append([]string{"feed"}, c.args...)...)
		if code != 0 || srv.lastPath != "/api/tools/"+c.tool || !strings.Contains(string(srv.lastBody), c.want) {
			t.Fatalf("%v: code=%d path=%s body=%s stderr=%s", c.args, code, srv.lastPath, srv.lastBody, stderr)
		}
	}
}

func TestFeedRankScoresPreserveItemIDs(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"updated":2}`)
	_, stderr, code := runCLI(t, srv.URL, "", "feed", "rank",
		"--score", "picks:https://www.youtube.com/watch?v=test-video=295.5",
		"--score", "hn:1=0.5")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if srv.lastPath != "/api/tools/feed_rank" {
		t.Fatalf("path %s", srv.lastPath)
	}
	var body struct {
		Scores map[string]float64 `json:"scores"`
	}
	if err := json.Unmarshal(srv.lastBody, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Scores) != 2 ||
		body.Scores["picks:https://www.youtube.com/watch?v=test-video"] != 295.5 ||
		body.Scores["hn:1"] != 0.5 {
		t.Fatalf("scores: %s", srv.lastBody)
	}
}

func TestFeedArgumentErrorsNeverReachTheServer(t *testing.T) {
	t.Parallel()
	srv := newStubServer(t, func(http.ResponseWriter, *http.Request) { t.Error("server reached") })
	for _, args := range [][]string{
		{"feed", "push", "--source", "x", "--bogus"},
		{"feed", "update"},
		{"feed", "remove"},
		{"feed", "save"},
		{"feed", "rank", "--score", "nonumber"},
		{"feed", "rank", "--score", "=1"},
		{"feed", "rank", "--score", "hn:1="},
		{"feed", "rank", "--score", "hn:1=invalid"},
		{"feed", "frobnicate"},
	} {
		if _, _, code := runCLI(t, srv.URL, "", args...); code != 2 {
			t.Fatalf("%v: code=%d", args, code)
		}
	}
}

func TestFeedHelpIsItsOwn(t *testing.T) {
	t.Parallel()
	out, _, code := runCLI(t, "http://127.0.0.1:1", "", "feed", "--help")
	if code != 0 || !strings.HasPrefix(out, "pdw feed - full control") {
		t.Fatalf("code=%d out=%.80q", code, out)
	}
}

func TestFeedMutationsCarryTheAgentFromTheEnvironment(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"removed":1}`)
	var outBuf, errBuf bytes.Buffer
	env := map[string]string{"PDW_API_URL": srv.URL, "PDW_SECRET_TOKEN": cliTestToken, "PDW_CLIENT_NAME": "t", "PASEO_AGENT_ID": "agent-123"}
	code := run([]string{"feed", "remove", "hn:1", "--reason", "stale"}, strings.NewReader(""), &outBuf, &errBuf, func(k string) string { return env[k] })
	if code != 0 || !strings.Contains(string(srv.lastBody), `"agent":"agent-123"`) || !strings.Contains(string(srv.lastBody), `"reason":"stale"`) {
		t.Fatalf("code=%d body=%s stderr=%s", code, srv.lastBody, errBuf.String())
	}
	env["PDW_AGENT_NAME"] = "muse-picks"
	run([]string{"feed", "rank", "hn:1", "--agent", "explicit"}, strings.NewReader(""), &outBuf, &errBuf, func(k string) string { return env[k] })
	if !strings.Contains(string(srv.lastBody), `"agent":"explicit"`) {
		t.Fatalf("an explicit --agent wins: %s", srv.lastBody)
	}
	run([]string{"feed", "get", "hn:1"}, strings.NewReader(""), &outBuf, &errBuf, func(k string) string { return env[k] })
	if strings.Contains(string(srv.lastBody), "agent") {
		t.Fatalf("a read sends no provenance: %s", srv.lastBody)
	}
}

func TestFeedHistoryPrintsEachVersionWithItsDiff(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"count":2,"versions":[`+
		`{"item_id":"hn:1","version":2,"action":"update","actor":"porygon","agent":"picker","reason":"typo","changed_fields":["title"],"diff":{"title":{"from":"Old","to":"New"}},"changed_at":"2026-10-20T12:00:00Z"},`+
		`{"item_id":"hn:1","version":1,"action":"create","actor":"porygon","changed_fields":[],"changed_at":"2026-10-20T11:00:00Z"}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "history", "hn:1")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{"hn:1 v2  update", "by porygon / picker", "reason: typo", `title: "Old" -> "New"`, "hn:1 v1  create"} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

func TestFeedStatsPrintsThePerSourceBlockForTheWindow(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"since":"2026-11-02T04:00:00Z","sessions":3,"events_by_type":{},"sources":[`+
		`{"source":"picks","items":40,"items_seen":40,"items_opened":21,"items_engaged":25,"avg_engagement_score":3.25,`+
		`"window_items_seen":10,"window_items_opened":4,"window_items_engaged":5,"window_avg_engagement_score":2.75},`+
		`{"source":"x","items":3,"items_seen":3,"avg_engagement_score":7.75,`+
		`"window_items_seen":0,"window_items_opened":0,"window_items_engaged":0,"window_avg_engagement_score":null}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "stats", "--since", "2d")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"per source (since 2026-11-02):",
		"picks                seen=10 opened=4 engaged=5 avg_engagement=2.75 all_time_avg=3.25\n",
		// Nothing seen in the window is no score, not a score of zero.
		"x                    seen=0 opened=0 engaged=0 avg_engagement=- all_time_avg=7.75\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Contains(out, "all time)") {
		t.Fatalf("still labelled all time:\n%s", out)
	}
}

func TestFeedGetShowsARemovedCardAndADeletedOnesSnapshot(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"item":{"item_id":"hn:1","source":"hn","key":"1","title":"T","tags":[],"score":2,"version":4,"removed_at":"2026-10-20T12:00:00Z","removed_reason":"stale","engagement":{"impressions":3}},"versions":4}`)
	out, _, code := runCLI(t, srv.URL, "", "feed", "show", "hn:1")
	if code != 0 || !strings.Contains(out, "hn:1  v4 of 4  REMOVED") || !strings.Contains(out, `title: "T"`) || !strings.Contains(out, "seen=3") {
		t.Fatalf("code=%d out=%s", code, out)
	}
	srv = feedStub(t, `{"deleted":true,"versions":3,"version":{"item_id":"hn:2","version":3,"action":"delete","actor":"postgres","changed_at":"2026-10-20T12:00:00Z","snapshot":{"item_key":"2","title":"Gone"}}}`)
	out, _, _ = runCLI(t, srv.URL, "", "feed", "get", "hn:2")
	if !strings.Contains(out, "DELETED") || !strings.Contains(out, `title: "Gone"`) {
		t.Fatalf("out=%s", out)
	}
}

// A card id is a url, and a url can hold a comma: --score repeats, it never splits.
func TestFeedRankScoreKeepsACommaInTheItemID(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"ranked":2}`)
	_, stderr, code := runCLI(t, srv.URL, "", "feed", "rank",
		"--score", "picks:https://example.com/topic,1.0.html=1",
		"--score", "hn:1=0.5")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	var body struct {
		Scores map[string]float64 `json:"scores"`
	}
	if err := json.Unmarshal(srv.lastBody, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Scores) != 2 || body.Scores["picks:https://example.com/topic,1.0.html"] != 1 || body.Scores["hn:1"] != 0.5 {
		t.Fatalf("scores: %s", srv.lastBody)
	}
}

func TestFeedStatsByTasteAsksForAndPrintsEachSection(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"since":"2026-11-10T00:00:00Z","sessions":1,"events_by_type":{},"sources":[],`+
		`"by_taste":[{"taste":"Education and youth","items_seen":36,"items_opened":2,"open_share":0.06,"avg_engagement_score":1.5,"live_unseen":4},`+
		`{"taste":"","items_seen":3,"items_opened":0,"open_share":0,"avg_engagement_score":null,"live_unseen":0}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "stats", "--source", "picks", "--since", "14d", "--by", "taste")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(string(srv.lastBody), `"by":"taste"`) {
		t.Fatalf("body: %s", srv.lastBody)
	}
	for _, want := range []string{
		"per taste (since 2026-11-10):",
		"  Education and youth                       seen=36 opened=2 open_share=0.06 avg_engagement=1.5 live_unseen=4\n",
		"  (no taste)                                seen=3 opened=0 open_share=0 avg_engagement=- live_unseen=0\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

func TestFeedStatsPrintsEachShareWithWhatHeWrote(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"since":"2026-11-22T00:00:00Z","sessions":1,"events_by_type":{},"sources":[],"shares":[`+
		`{"item_id":"picks:https://example.com/contest","title":"A student game-dev contest","shared_at":"2026-11-24T01:20:11Z",`+
		`"message":{"adapter":"gmail_email","event_id":"m1","snippet":"Worth a look:\na student game-dev contest"}},`+
		`{"item_id":"picks:https://example.com/quiet","title":"Quiet card","shared_at":"2026-11-24T01:12:03Z","message":null}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "stats", "--since", "2d")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"shares:\n",
		"  2026-11-24T01:20:11Z picks:https://example.com/contest  A student game-dev contest  -> gmail_email m1: Worth a look: a student game-dev contest\n",
		"  2026-11-24T01:12:03Z picks:https://example.com/quiet  Quiet card  -> no message found\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

func TestFeedStatsByTagAsksForAndPrintsEachTag(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"since":"2026-11-05T00:00:00Z","sessions":1,"events_by_type":{},"sources":[],`+
		`"by_tag":[{"tag":"games","items_seen":40,"items_opened":1,"open_share":0.03,"avg_engagement_score":0.5,"live_unseen":12},`+
		`{"tag":"video-games","items_seen":0,"items_opened":0,"open_share":null,"avg_engagement_score":null,"live_unseen":3}]}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "stats", "--source", "picks", "--since", "21d", "--by", "tag")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	if !strings.Contains(string(srv.lastBody), `"by":"tag"`) {
		t.Fatalf("body: %s", srv.lastBody)
	}
	for _, want := range []string{
		"per tag (since 2026-11-05):",
		"  games                                     seen=40 opened=1 open_share=0.03 avg_engagement=0.5 live_unseen=12\n",
		"  video-games                               seen=0 opened=0 open_share=- avg_engagement=- live_unseen=3\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
}

func TestFeedPushPrintsStockNoteForCreatedCardsOnly(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"created":1,"updated":1,"items":[`+
		`{"item_id":"picks:https://x.test/1","status":"created","stock":{`+
		`"section":{"name":"Internet and creator culture","live_unseen":9,"items_seen":20,"items_opened":4,"open_share":0.2,"window_days":14},`+
		`"tags":[{"name":"games","live_unseen":12,"items_seen":40,"items_opened":1,"open_share":0.03,"window_days":21,"warning":true},`+
		`{"name":"steam","live_unseen":3,"items_seen":0,"items_opened":0,"open_share":null,"window_days":21}]}},`+
		`{"item_id":"picks:https://x.test/2","status":"updated"}]}`)
	out, stderr, code := runCLI(t, srv.URL, `[{"title":"a"},{"title":"b"}]`, "feed", "push", "--source", "picks")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	want := "    stock: section 'Internet and creator culture' 9 unseen (20% opened 14d); tags games 12 unseen (3% opened 21d)!, steam 3\n"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in:\n%s", want, out)
	}
	if strings.Count(out, "stock:") != 1 {
		t.Fatalf("updated card must not print stock:\n%s", out)
	}
}

// One line says what the phone runs, so an OTA that never reached it shows the
// day it happens: an update days old beside its runtime.
func TestFeedStatsPrintsThePhonesUpdateAgeAndRuntime(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"since":"2026-12-02T05:00:00Z","sessions":7,"events_by_type":{},"sources":[],`+
		`"phone_app":{"device":"Pixel Test","seen_at":"2026-12-04T03:28:56.963Z","update_id":"01a2169f-1199-78c5-8264-49f44a526533",`+
		`"update_published_at":"2026-11-26T06:50:53.209Z","update_age_days":7.94,"channel":"preview",`+
		`"runtime_version":"334fac3b1bc811654debffce6ec0ea6d42239c6d"}}`)
	out, stderr, code := runCLI(t, srv.URL, "", "feed", "stats", "--since", "2d")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	want := "phone app (Pixel Test, last seen 2026-12-04T03:28:56Z): update 01a2169f-1199-78c5-8264-49f44a526533" +
		" published 2026-11-26 06:50:53 UTC, 7.9 days old, runtime 334fac3b1bc811654debffce6ec0ea6d42239c6d, channel preview\n"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in:\n%s", want, out)
	}

	// A build that predates runtime_version, running its embedded bundle.
	srv = feedStub(t, `{"since":"2026-12-02T05:00:00Z","sessions":1,"events_by_type":{},"sources":[],`+
		`"phone_app":{"device":"Pixel Test","seen_at":"2026-12-04T03:28:56Z","update_id":"embedded",`+
		`"update_published_at":null,"update_age_days":null,"channel":"preview","runtime_version":""}}`)
	out, _, _ = runCLI(t, srv.URL, "", "feed", "stats", "--since", "2d")
	want = "phone app (Pixel Test, last seen 2026-12-04T03:28:56Z): update embedded" +
		" (no publish time), runtime not reported, channel preview\n"
	if !strings.Contains(out, want) {
		t.Fatalf("missing %q in:\n%s", want, out)
	}
}

// The push's article check prints beside stock, so an agent sees at once
// which new card the phone will show without an article.
func TestFeedPushPrintsTheReaderCheck(t *testing.T) {
	t.Parallel()
	srv := feedStub(t, `{"created":3,"updated":1,"items":[`+
		`{"item_id":"picks:https://a.test/1","status":"created","reader":"ok (1520 words)","stock":{`+
		`"section":{"name":"Space","live_unseen":2,"items_seen":0,"items_opened":0,"open_share":null,"window_days":14}}},`+
		`{"item_id":"picks:https://a.test/2","status":"created","reader":"the page answered HTTP 403"},`+
		`{"item_id":"picks:https://a.test/3","status":"updated","reader":"timeout"},`+
		`{"item_id":"picks:https://x.com/a/status/1","status":"created"}]}`)
	out, stderr, code := runCLI(t, srv.URL, `[{"title":"a"}]`, "feed", "push", "--source", "picks")
	if code != 0 {
		t.Fatalf("code=%d stderr=%s", code, stderr)
	}
	for _, want := range []string{
		"  created  picks:https://a.test/1\n    stock: section 'Space' 2 unseen\n    reader: ok (1520 words)\n",
		"  created  picks:https://a.test/2\n    reader: the page answered HTTP 403\n",
		"  updated  picks:https://a.test/3\n    reader: timeout\n",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in:\n%s", want, out)
		}
	}
	if strings.Count(out, "reader:") != 3 {
		t.Fatalf("a card without reader must print none:\n%s", out)
	}
}
