package browserhistory

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

const chromiumSchema = `CREATE TABLE urls(id INTEGER PRIMARY KEY AUTOINCREMENT,url LONGVARCHAR,title LONGVARCHAR,visit_count INTEGER DEFAULT 0 NOT NULL,typed_count INTEGER DEFAULT 0 NOT NULL,last_visit_time INTEGER NOT NULL,hidden INTEGER DEFAULT 0 NOT NULL);
CREATE TABLE visits(id INTEGER PRIMARY KEY AUTOINCREMENT,url INTEGER NOT NULL,visit_time INTEGER NOT NULL,from_visit INTEGER,external_referrer_url TEXT,transition INTEGER DEFAULT 0 NOT NULL,segment_id INTEGER,visit_duration INTEGER DEFAULT 0 NOT NULL,incremented_omnibox_typed_score BOOLEAN DEFAULT FALSE NOT NULL,opener_visit INTEGER,originator_cache_guid TEXT,originator_visit_id INTEGER,originator_from_visit INTEGER,originator_opener_visit INTEGER,is_known_to_sync BOOLEAN DEFAULT FALSE NOT NULL,consider_for_ntp_most_visited BOOLEAN DEFAULT FALSE NOT NULL,visited_link_id INTEGER DEFAULT 0 NOT NULL,app_id TEXT);
CREATE TABLE keyword_search_terms (keyword_id INTEGER NOT NULL,url_id INTEGER NOT NULL,term LONGVARCHAR NOT NULL,normalized_term LONGVARCHAR NOT NULL);
CREATE TABLE visit_source(id INTEGER PRIMARY KEY,source INTEGER NOT NULL);`

const safariSchema = `CREATE TABLE history_items (id INTEGER PRIMARY KEY AUTOINCREMENT, url TEXT NOT NULL UNIQUE, domain_expansion TEXT NULL, visit_count INTEGER NOT NULL, daily_visit_counts BLOB NOT NULL DEFAULT x'', weekly_visit_counts BLOB NULL, autocomplete_triggers BLOB NULL, should_recompute_derived_visit_counts INTEGER NOT NULL DEFAULT 0, visit_count_score INTEGER NOT NULL DEFAULT 0, status_code INTEGER NOT NULL DEFAULT 0);
CREATE TABLE history_visits (id INTEGER PRIMARY KEY AUTOINCREMENT, history_item INTEGER NOT NULL REFERENCES history_items(id) ON DELETE CASCADE, visit_time REAL NOT NULL, title TEXT NULL, load_successful BOOLEAN NOT NULL DEFAULT 1, http_non_get BOOLEAN NOT NULL DEFAULT 0, synthesized BOOLEAN NOT NULL DEFAULT 0, redirect_source INTEGER NULL UNIQUE REFERENCES history_visits(id) ON DELETE CASCADE, redirect_destination INTEGER NULL UNIQUE REFERENCES history_visits(id) ON DELETE CASCADE, origin INTEGER NOT NULL DEFAULT 0, generation INTEGER NOT NULL DEFAULT 0, attributes INTEGER NOT NULL DEFAULT 0, score INTEGER NOT NULL DEFAULT 0);`

var fixtureTime = time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC)

func chromiumMicros(t time.Time) int64  { return (t.Unix() + 11644473600) * 1_000_000 }
func safariSeconds(t time.Time) float64 { return float64(t.Unix() - 978307200) }

const (
	linkChainBoth  = 0x30000000     // LINK, chain start + end: an ordinary click
	typedChainBoth = 0x30000000 | 1 // TYPED in the omnibox
	redirectHop    = 0x10000000     // LINK, chain start without end: redirected onward
	serverRedirect = 0xA0000000     // LINK, chain end via server redirect
	autoSubframe   = 0x30000000 | 3
)

func writeChromium(t *testing.T, path string, statements ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	testfixtures.ExecScript(t, path, append([]string{chromiumSchema}, statements...)...)
}

func chromiumVisit(id, urlID int64, at time.Time, transition int64) string {
	return fmt.Sprintf("INSERT INTO visits (id, url, visit_time, from_visit, transition, visit_duration, originator_cache_guid) VALUES (%d, %d, %d, 0, %d, 2500000, '')", id, urlID, chromiumMicros(at), transition)
}

// fakeHome builds Chrome (two profiles + a system profile), Brave and Safari.
func fakeHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	chrome := filepath.Join(home, "Library/Application Support/Google/Chrome")
	writeChromium(t, filepath.Join(chrome, "Default", "History"),
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, 'https://example.com/a', 'Example A', 0)",
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (2, 'https://www.google.com/search?q=synthetic+query&oq=x', 'synthetic query - Google Search', 0)",
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (3, 'https://short.example/r', '', 0)",
		"INSERT INTO keyword_search_terms VALUES (2, 2, 'Synthetic Query', 'synthetic query')",
		chromiumVisit(1, 1, fixtureTime, linkChainBoth),
		chromiumVisit(2, 2, fixtureTime.Add(time.Minute), typedChainBoth),
		chromiumVisit(3, 3, fixtureTime.Add(2*time.Minute), redirectHop),
		chromiumVisit(4, 1, fixtureTime.Add(2*time.Minute), serverRedirect),
		chromiumVisit(5, 1, fixtureTime.Add(3*time.Minute), autoSubframe),
		// A visit another device recorded and Chrome sync delivered.
		fmt.Sprintf("INSERT INTO visits (id, url, visit_time, transition, originator_cache_guid) VALUES (6, 1, %d, %d, 'other-device')", chromiumMicros(fixtureTime.Add(4*time.Minute)), linkChainBoth),
		// No time: unusable, skipped, but still advances the mark.
		"INSERT INTO visits (id, url, visit_time, transition) VALUES (7, 1, 0, 0)",
	)
	writeChromium(t, filepath.Join(chrome, "Profile 1", "History"),
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, 'https://work.example/', 'Work', 0)",
		chromiumVisit(1, 1, fixtureTime, linkChainBoth),
	)
	writeChromium(t, filepath.Join(chrome, "System Profile", "History"),
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, 'https://system.example/', 'System', 0)",
		chromiumVisit(1, 1, fixtureTime, linkChainBoth),
	)
	if err := os.WriteFile(filepath.Join(chrome, "Local State"), []byte(`{"profile":{"info_cache":{"Default":{"name":"Personal"},"Profile 1":{"name":"Work"}}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	writeChromium(t, filepath.Join(home, "Library/Application Support/BraveSoftware/Brave-Browser/Default/History"),
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, 'https://brave.example/', 'Brave page', 0)",
		chromiumVisit(1, 1, fixtureTime, linkChainBoth),
	)
	safari := filepath.Join(home, "Library/Safari")
	if err := os.MkdirAll(safari, 0o755); err != nil {
		t.Fatal(err)
	}
	testfixtures.ExecScript(t, filepath.Join(safari, "History.db"), safariSchema,
		"INSERT INTO history_items (id, url, visit_count) VALUES (1, 'http://redirect.example/', 1)",
		"INSERT INTO history_items (id, url, visit_count) VALUES (2, 'https://duckduckgo.com/?q=safari+term', 1)",
		"INSERT INTO history_items (id, url, visit_count) VALUES (3, 'https://phone.example/', 1)",
		fmt.Sprintf("INSERT INTO history_visits (id, history_item, visit_time, title, redirect_destination) VALUES (1, 1, %f, '', 2)", safariSeconds(fixtureTime)),
		fmt.Sprintf("INSERT INTO history_visits (id, history_item, visit_time, title, redirect_source) VALUES (2, 2, %f, 'safari term at DuckDuckGo', 1)", safariSeconds(fixtureTime)),
		fmt.Sprintf("INSERT INTO history_visits (id, history_item, visit_time, title, origin) VALUES (3, 3, %f, 'From the phone', 1)", safariSeconds(fixtureTime.Add(time.Hour))),
	)
	return home
}

func TestTimeConversions(t *testing.T) {
	t.Parallel()
	if got, ok := ChromiumTime(chromiumMicros(fixtureTime)); !ok || !got.Equal(fixtureTime) {
		t.Fatalf("chromium = %v %v", got, ok)
	}
	if got, ok := SafariTime(safariSeconds(fixtureTime)); !ok || !got.Equal(fixtureTime) {
		t.Fatalf("safari = %v %v", got, ok)
	}
	if _, ok := ChromiumTime(0); ok {
		t.Fatal("zero chromium time must be unset")
	}
	if _, ok := SafariTime(0); ok {
		t.Fatal("zero safari time must be unset")
	}
}

func TestChromiumTransition(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		raw      int64
		name     string
		redirect bool
	}{
		{linkChainBoth, "link", false},
		{typedChainBoth, "typed", false},
		{redirectHop, "link", true},
		{serverRedirect, "link", false},
		{autoSubframe, "auto_subframe", false},
		{0x30000000 | 8, "reload", false},
		{0x30000000 | 99, "unknown", false},
	} {
		name, redirect := ChromiumTransition(tc.raw)
		if name != tc.name || redirect != tc.redirect {
			t.Fatalf("%#x = %s %v, want %s %v", tc.raw, name, redirect, tc.name, tc.redirect)
		}
	}
}

func TestSearchTermFromURL(t *testing.T) {
	t.Parallel()
	for raw, want := range map[string]string{
		"https://www.google.com/search?q=hello+world": "hello world",
		"https://www.google.co.uk/search?q=tea":       "tea",
		"https://duckduckgo.com/?q=ducks&ia=web":      "ducks",
		"https://www.bing.com/search?q=bing+it":       "bing it",
		"https://search.brave.com/search?q=brave":     "brave",
		"https://kagi.com/search?q=kagi":              "kagi",
		"https://www.google.com/maps?q=not+a+search":  "",
		"https://example.com/search?q=not+an+engine":  "",
		"https://notgoogle.example/search?q=nope":     "",
		"chrome://history/?q=internal":                "",
	} {
		if got := SearchTermFromURL(raw); got != want {
			t.Fatalf("%s = %q, want %q", raw, got, want)
		}
	}
}

func TestDiscoverProfilesNamesProfilesAndSkipsMachinery(t *testing.T) {
	t.Parallel()
	home := fakeHome(t)
	profiles, _, err := DiscoverProfiles(home, DefaultBrowsers)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, p := range profiles {
		got = append(got, p.Browser+"/"+p.Key+"="+p.Name)
	}
	want := "chrome/Default=Personal chrome/Profile 1=Work brave/Default=Default safari/Default=Default"
	if strings.Join(got, " ") != want {
		t.Fatalf("profiles = %v", got)
	}
	// A Mac with none of the browsers is not an error.
	if profiles, _, err := DiscoverProfiles(t.TempDir(), DefaultBrowsers); err != nil || len(profiles) != 0 {
		t.Fatalf("empty home = %v %v", profiles, err)
	}
}

func TestSnapshotReadsVisitsStillInTheWAL(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	live := filepath.Join(dir, "History")
	writeChromium(t, live, "PRAGMA journal_mode=WAL")
	db, err := sql.Open("sqlite", live)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	for _, statement := range []string{
		"PRAGMA wal_autocheckpoint=0",
		"INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, 'https://wal.example/', 'In the WAL', 0)",
		chromiumVisit(1, 1, fixtureTime, linkChainBoth),
	} {
		if _, err := db.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	if info, err := os.Stat(live + "-wal"); err != nil || info.Size() == 0 {
		t.Fatalf("expected a non-empty WAL: %v", err)
	}
	copyDir := t.TempDir()
	snapshot, err := Snapshot(live, copyDir)
	if err != nil {
		t.Fatal(err)
	}
	copyDB, err := common.OpenSQLite(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	visits, err := ScanVisits(copyDB, EngineChromium, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(visits) != 1 || visits[0].Title != "In the WAL" {
		t.Fatalf("visits = %+v", visits)
	}
}

func TestMain(m *testing.M) {
	common.OverrideBeforeUploadCheck = func() string { return "" }
	code := m.Run()
	common.OverrideBeforeUploadCheck = nil
	os.Exit(code)
}

func runCLI(t *testing.T, args []string, env map[string]string, cfg ingestclient.Config) (int, string, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := Run(args, strings.NewReader(""), &out, &errOut, func(k string) string { return env[k] }, cfg)
	return code, out.String(), errOut.String()
}

func cliSetup(t *testing.T) (map[string]string, []string, string) {
	home := fakeHome(t)
	root := t.TempDir()
	env := map[string]string{
		"BROWSER_HISTORY_ACCOUNT": "owner@example.com",
		"BROWSER_HISTORY_DEVICE":  "testmac",
		"BROWSER_HISTORY_HOME":    home,
		"PDW_INGEST_PROJECT_DIR":  root,
	}
	return env, []string{"--state-file", filepath.Join(root, "state.sqlite"), "--lock-file", filepath.Join(root, "state.lock")}, home
}

func uploadedRecords(app *testfixtures.FakeApp) []map[string]any {
	var records []map[string]any
	for _, call := range app.Calls() {
		if call.Path != "/ingest/browser-history/batch" {
			continue
		}
		records = append(records, testfixtures.DecodeGzipJSONL(call.Body)...)
	}
	return records
}

func byKey(records []map[string]any) map[string]map[string]any {
	out := map[string]map[string]any{}
	for _, envelope := range records {
		record := envelope["record"].(map[string]any)
		out[fmt.Sprintf("%s/%s/%s", record["browser"], record["profile"], record["visit_id"])] = record
	}
	return out
}

func TestRunUploadsEveryBrowserThenOnlyNewVisits(t *testing.T) {
	t.Parallel()
	env, args, home := cliSetup(t)
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	code, out, errOut := runCLI(t, args, env, cfg)
	if code != 0 {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	if !strings.Contains(out, "profiles=4 visits=11 searches=2 batches=4") {
		t.Fatalf("summary: %q", out)
	}
	records := uploadedRecords(app)
	if records[0]["source"] != "browser_history" || records[0]["account"] != "owner@example.com" || records[0]["record_type"] != "visit" {
		t.Fatalf("envelope = %v", records[0])
	}
	visits := byKey(records)
	if len(visits) != 11 {
		t.Fatalf("visits = %d: %v", len(visits), visits)
	}
	search := visits["chrome/Default/2"]
	if search["search_term"] != "Synthetic Query" || search["transition"] != "typed" || search["device"] != "testmac" ||
		search["profile_name"] != "Personal" || search["host"] != "www.google.com" || search["visited_at"] != "2026-10-01T12:01:00+00:00" {
		t.Fatalf("search visit = %v", search)
	}
	if visits["chrome/Default/3"]["is_redirect"] != true || visits["chrome/Default/1"]["is_redirect"] != false {
		t.Fatal("redirect hop not flagged")
	}
	if visits["chrome/Default/6"]["is_synced"] != true || visits["chrome/Default/1"]["is_synced"] != false {
		t.Fatal("synced visit not flagged")
	}
	if visits["chrome/Default/1"]["visit_duration_ms"] != float64(2500) {
		t.Fatalf("duration = %v", visits["chrome/Default/1"]["visit_duration_ms"])
	}
	if _, ok := visits["chrome/Default/7"]; ok {
		t.Fatal("a visit with no time must not ship")
	}
	if _, ok := visits["chrome/System Profile/1"]; ok {
		t.Fatal("the system profile must not ship")
	}
	safariSearch := visits["safari/Default/2"]
	if safariSearch["search_term"] != "safari term" || safariSearch["visited_at"] != "2026-10-01T12:00:00+00:00" || safariSearch["transition"] != "" {
		t.Fatalf("safari visit = %v", safariSearch)
	}
	if visits["safari/Default/1"]["is_redirect"] != true || visits["safari/Default/3"]["is_synced"] != true {
		t.Fatal("safari redirect/synced flags wrong")
	}

	// C11: every run posts the device's own newest visit, in the field the
	// upload carries as visited_at, so a healthy source lands.
	newest := ""
	for _, visit := range visits {
		if at := visit["visited_at"].(string); at > newest {
			newest = at
		}
	}
	var observation map[string]any
	for _, call := range app.Calls() {
		if call.Path == "/ingest/source-observation" {
			json.Unmarshal(call.Body, &observation)
		}
	}
	if observation["pipeline"] != "browser_history" || observation["scope"] != "owner@example.com/testmac" ||
		observation["upstream_newest_at"] != newest {
		t.Fatalf("observation = %v, newest uploaded = %s", observation, newest)
	}

	// Nothing new: nothing uploaded.
	before := len(uploadedRecords(app))
	if code, out, _ := runCLI(t, args, env, cfg); code != 0 || !strings.Contains(out, "visits=0") || len(uploadedRecords(app)) != before {
		t.Fatalf("second run: code=%d out=%q records=%d", code, out, len(uploadedRecords(app))-before)
	}

	// One new visit: only it ships.
	db, err := sql.Open("sqlite", filepath.Join(home, "Library/Application Support/Google/Chrome/Default/History"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(chromiumVisit(8, 1, fixtureTime.Add(time.Hour), linkChainBoth)); err != nil {
		t.Fatal(err)
	}
	db.Close()
	code, out, _ = runCLI(t, args, env, cfg)
	newRecords := uploadedRecords(app)[len(records):]
	if code != 0 || len(newRecords) != 1 || newRecords[0]["record"].(map[string]any)["visit_id"] != "8" {
		t.Fatalf("third run: code=%d out=%q new=%v", code, out, newRecords)
	}
}

func TestRunRespectsLimitAndBrowserFilter(t *testing.T) {
	t.Parallel()
	env, args, _ := cliSetup(t)
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	if code, out, errOut := runCLI(t, append(args, "--browser", "safari", "--limit", "2"), env, cfg); code != 0 || !strings.Contains(out, "visits=2") {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	for key := range byKey(uploadedRecords(app)) {
		if !strings.HasPrefix(key, "safari/") {
			t.Fatalf("unexpected %s", key)
		}
	}
	if code, _, errOut := runCLI(t, append(args, "--browser", "firefox"), env, cfg); code != 2 || !strings.Contains(errOut, "unknown browser") {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
}

func TestUnreadableSafariFailsAfterTheOtherBrowsersUpload(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-000 file")
	}
	env, args, home := cliSetup(t)
	safari := filepath.Join(home, "Library/Safari/History.db")
	if err := os.Chmod(safari, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(safari, 0o644) })
	app := testfixtures.NewFakeApp(t)
	code, out, errOut := runCLI(t, args, env, ingestclient.Config{BaseURL: app.URL(), Token: "secret"})
	if code != 1 || !strings.Contains(errOut, "Full Disk Access") || !strings.Contains(out, "failed=1") {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	if got := len(byKey(uploadedRecords(app))); got != 8 {
		t.Fatalf("chromium visits uploaded = %d, want 8", got)
	}
}

// macOS can refuse the whole of Chrome's data folder, not only Safari's
// History.db. That must not stop the other browsers, and the error must say
// what to grant.
func TestUnreadableChromeFolderFailsAfterTheOtherBrowsersUpload(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-000 folder")
	}
	env, args, home := cliSetup(t)
	chrome := filepath.Join(home, "Library/Application Support/Google/Chrome")
	if err := os.Chmod(chrome, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(chrome, 0o755) })
	app := testfixtures.NewFakeApp(t)
	code, out, errOut := runCLI(t, args, env, ingestclient.Config{BaseURL: app.URL(), Token: "secret"})
	if code != 1 || !strings.Contains(errOut, "Full Disk Access") || !strings.Contains(errOut, "Google/Chrome") || !strings.Contains(out, "failed=1") {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	browsers := map[string]bool{}
	for key := range byKey(uploadedRecords(app)) {
		browsers[strings.SplitN(key, "/", 2)[0]] = true
	}
	if browsers["chrome"] || !browsers["brave"] || !browsers["safari"] {
		t.Fatalf("uploaded browsers = %v, want brave and safari only", browsers)
	}
}

// writeHistory replaces a browser's main history with visits ids[0], ids[1], ...
// one minute apart from start. A new file stands for a cleared history: Chromium
// drops and creates its visits table again, so ids restart at 1.
func writeHistory(t *testing.T, home, browser string, start time.Time, ids ...int64) string {
	t.Helper()
	paths := map[string]string{
		"brave":  "Library/Application Support/BraveSoftware/Brave-Browser/Default/History",
		"safari": "Library/Safari/History.db",
	}
	path := filepath.Join(home, paths[browser])
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	page := fmt.Sprintf("https://%s.example/%d", browser, start.Unix())
	var statements []string
	if browser == "safari" {
		statements = append(statements, safariSchema, fmt.Sprintf("INSERT INTO history_items (id, url, visit_count) VALUES (1, '%s', 1)", page))
	} else {
		statements = append(statements, chromiumSchema, fmt.Sprintf("INSERT INTO urls (id, url, title, last_visit_time) VALUES (1, '%s', 'Page', 0)", page))
	}
	for i, id := range ids {
		at := start.Add(time.Duration(i) * time.Minute)
		if browser == "safari" {
			statements = append(statements, fmt.Sprintf("INSERT INTO history_visits (id, history_item, visit_time) VALUES (%d, 1, %f)", id, safariSeconds(at)))
		} else {
			statements = append(statements, chromiumVisit(id, 1, at, linkChainBoth))
		}
	}
	testfixtures.ExecScript(t, path, statements...)
	return path
}

// uploadRun returns a function that runs the uploader for one browser and
// gives back the visits that run sent, as "id@visited_at".
func uploadRun(t *testing.T, env map[string]string, args []string, browser string) func(extra ...string) []string {
	t.Helper()
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	seen := 0
	return func(extra ...string) []string {
		t.Helper()
		all := append(append(append([]string{}, args...), "--browser", browser), extra...)
		if code, _, errOut := runCLI(t, all, env, cfg); code != 0 {
			t.Fatalf("code=%d stderr=%q", code, errOut)
		}
		records := uploadedRecords(app)
		sent := []string{}
		for _, envelope := range records[seen:] {
			record := envelope["record"].(map[string]any)
			sent = append(sent, fmt.Sprintf("%s@%s", record["visit_id"], record["visited_at"]))
		}
		seen = len(records)
		return sent
	}
}

// visitsFrom is what uploadRun reports for writeHistory(start, ids...).
func visitsFrom(start time.Time, ids ...int64) []string {
	out := []string{}
	for i, id := range ids {
		out = append(out, fmt.Sprintf("%d@%s", id, common.ISOFormat(start.Add(time.Duration(i)*time.Minute))))
	}
	return out
}

func wantSent(t *testing.T, step string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: sent %v, want %v", step, got, want)
	}
}

// A cleared history reuses the ids below the upload mark. Every visit of the
// new one uploads whether its ids stop below the mark, at it or past it, and
// the run after that sends nothing.
func TestRecreatedHistoryIsReadFromTheStart(t *testing.T) {
	t.Parallel()
	later := fixtureTime.Add(24 * time.Hour)
	for _, browser := range []string{"brave", "safari"} {
		for name, ids := range map[string][]int64{
			"ids below the mark":    {1, 2},
			"ids 1 to 3, at it":     {1, 2, 3},
			"ids already past it":   {1, 2, 3, 4, 5},
			"the mark's id skipped": {1, 2, 4},
		} {
			t.Run(browser+", "+name, func(t *testing.T) {
				env, args, home := cliSetup(t)
				run := uploadRun(t, env, args, browser)
				writeHistory(t, home, browser, fixtureTime, 1, 2, 3)
				wantSent(t, "first run", run(), visitsFrom(fixtureTime, 1, 2, 3))

				writeHistory(t, home, browser, later, ids...)
				wantSent(t, "after the clear", run(), visitsFrom(later, ids...))
				wantSent(t, "the run after", run(), nil)
			})
		}
	}
	t.Run("the same page and id at another time", func(t *testing.T) {
		env, args, home := cliSetup(t)
		run := uploadRun(t, env, args, "brave")
		page := "UPDATE urls SET url = 'https://same.example/'"
		testfixtures.ExecScript(t, writeHistory(t, home, "brave", fixtureTime, 1), page)
		wantSent(t, "first run", run(), visitsFrom(fixtureTime, 1))
		testfixtures.ExecScript(t, writeHistory(t, home, "brave", later, 1), page)
		wantSent(t, "after the clear", run(), visitsFrom(later, 1))
	})
	t.Run("another page at the same id and time", func(t *testing.T) {
		env, args, home := cliSetup(t)
		run := uploadRun(t, env, args, "brave")
		path := writeHistory(t, home, "brave", fixtureTime, 1)
		wantSent(t, "first run", run(), visitsFrom(fixtureTime, 1))
		testfixtures.ExecScript(t, path, "UPDATE urls SET url = 'https://other.example/'")
		wantSent(t, "after the clear", run(), visitsFrom(fixtureTime, 1))
	})
	t.Run("a cleared history with no visit yet", func(t *testing.T) {
		env, args, home := cliSetup(t)
		run := uploadRun(t, env, args, "brave")
		writeHistory(t, home, "brave", fixtureTime, 1, 2, 3)
		run()
		writeHistory(t, home, "brave", later)
		wantSent(t, "empty", run(), nil)
		writeHistory(t, home, "brave", later, 1)
		wantSent(t, "its first visit", run(), visitsFrom(later, 1))
	})
}

// A re-read that --limit cuts short goes on from where it stopped.
func TestAnInterruptedReReadContinues(t *testing.T) {
	t.Parallel()
	env, args, home := cliSetup(t)
	run := uploadRun(t, env, args, "brave")
	writeHistory(t, home, "brave", fixtureTime, 1, 2, 3)
	run()
	later := fixtureTime.Add(24 * time.Hour)
	writeHistory(t, home, "brave", later, 1, 2, 3, 4, 5)
	want := visitsFrom(later, 1, 2, 3, 4, 5)
	wantSent(t, "first part", run("--limit", "2"), want[:2])
	wantSent(t, "second part", run("--limit", "2"), want[2:4])
	wantSent(t, "the rest", run(), want[4:])
	wantSent(t, "nothing left", run(), nil)
}

// A state file from before the mark's time and address were kept cannot say
// which history its mark is from: that profile is sent once more in full, so
// no visit is lost, and later runs send only what is new.
func TestAStateFileWithoutTheMarksVisitLosesNothing(t *testing.T) {
	t.Parallel()
	later := fixtureTime.Add(24 * time.Hour)
	for name, start := range map[string]time.Time{"same history": fixtureTime, "cleared since": later} {
		t.Run(name, func(t *testing.T) {
			env, args, home := cliSetup(t)
			testfixtures.ExecScript(t, args[1],
				"CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT '')",
				"INSERT INTO metadata VALUES ('schema_version', '1'), ('account', 'owner@example.com'), ('device', 'testmac')",
				`CREATE TABLE upload_state (browser TEXT NOT NULL, profile TEXT NOT NULL,
					last_visit_id INTEGER NOT NULL DEFAULT 0, last_success_at TEXT NOT NULL DEFAULT '', PRIMARY KEY (browser, profile))`,
				"INSERT INTO upload_state VALUES ('brave', 'Default', 3, '2026-10-01T12:05:00+00:00')",
			)
			run := uploadRun(t, env, args, "brave")
			path := writeHistory(t, home, "brave", start, 1, 2, 3, 4)
			wantSent(t, "first run", run(), visitsFrom(start, 1, 2, 3, 4))
			wantSent(t, "second run", run(), nil)
			testfixtures.ExecScript(t, path, chromiumVisit(5, 1, start.Add(4*time.Minute), linkChainBoth))
			wantSent(t, "a new visit", run(), visitsFrom(start, 1, 2, 3, 4, 5)[4:])
		})
	}
}

// Browsers drop old visits (Chromium after 90 days), and a person can delete
// one. When the mark's own visit goes, what is left is sent once more -- the
// warehouse already holds it -- and the next run sends nothing.
func TestAnExpiredMarkVisitCostsAtMostOneReSend(t *testing.T) {
	t.Parallel()
	all := visitsFrom(fixtureTime, 1, 2, 3, 4)
	for name, c := range map[string]struct {
		change string
		want   []string
	}{
		"only the mark's visit":            {"DELETE FROM visits WHERE id = 3", all[:2]},
		"every visit":                      {"DELETE FROM visits", nil},
		"older visits, the mark stays":     {"DELETE FROM visits WHERE id < 3", nil},
		"the mark's visit, and a new came": {"DELETE FROM visits WHERE id = 3; " + chromiumVisit(4, 1, fixtureTime.Add(3*time.Minute), linkChainBoth), []string{all[0], all[1], all[3]}},
		"every visit, and a new came":      {"DELETE FROM visits; " + chromiumVisit(4, 1, fixtureTime.Add(3*time.Minute), linkChainBoth), all[3:]},
	} {
		t.Run(name, func(t *testing.T) {
			env, args, home := cliSetup(t)
			run := uploadRun(t, env, args, "brave")
			path := writeHistory(t, home, "brave", fixtureTime, 1, 2, 3)
			wantSent(t, "first run", run(), all[:3])
			testfixtures.ExecScript(t, path, c.change)
			wantSent(t, "after it went", run(), c.want)
			wantSent(t, "second run after", run(), nil)
			wantSent(t, "third run after", run(), nil)
		})
	}
}

func TestRunHelpAndAccount(t *testing.T) {
	t.Parallel()
	code, out, _ := runCLI(t, []string{"--help"}, nil, ingestclient.Config{})
	if code != 0 || !strings.Contains(out, "pdw ingest browser-history") {
		t.Fatalf("help: %d %q", code, out)
	}
	env, args, _ := cliSetup(t)
	delete(env, "BROWSER_HISTORY_ACCOUNT")
	if code, _, errOut := runCLI(t, args, env, ingestclient.Config{BaseURL: "http://x", Token: "t"}); code != 1 || !strings.Contains(errOut, "BROWSER_HISTORY_ACCOUNT") {
		t.Fatalf("code=%d stderr=%q", code, errOut)
	}
}

func TestDryRunSendsNothingAndKeepsNoState(t *testing.T) {
	t.Parallel()
	env, args, _ := cliSetup(t)
	code, out, errOut := runCLI(t, append(args, "--dry-run"), env, ingestclient.Config{})
	if code != 0 || !strings.Contains(out, "visits=11") || !strings.Contains(out, "dry-run-1") {
		t.Fatalf("code=%d out=%q stderr=%q", code, out, errOut)
	}
	if _, err := os.Stat(args[1]); !os.IsNotExist(err) {
		t.Fatalf("dry run wrote state: %v", err)
	}
}

func observations(app *testfixtures.FakeApp) []map[string]any {
	var out []map[string]any
	for _, call := range app.Calls() {
		if call.Path == "/ingest/source-observation" {
			var observation map[string]any
			_ = json.Unmarshal(call.Body, &observation)
			out = append(out, observation)
		}
	}
	return out
}

// C11: a browser or profile that could not be read is said with the newest
// visit of the others, so the detector cannot read ok over it. A browser that
// is not installed is not a refusal, and access granted again clears it.
func TestTheObservationSaysWhatCouldNotBeRead(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-000 file")
	}
	const (
		chrome     = "Library/Application Support/Google/Chrome"
		brave      = "Library/Application Support/BraveSoftware/Brave-Browser"
		safariMain = "Library/Safari/History.db"
	)
	refuse := func(path string) func(*testing.T, string) {
		return func(t *testing.T, home string) {
			t.Helper()
			if err := os.Chmod(filepath.Join(home, path), 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { os.Chmod(filepath.Join(home, path), 0o755) })
		}
	}
	all := func(changes ...func(*testing.T, string)) func(*testing.T, string) {
		return func(t *testing.T, home string) {
			t.Helper()
			for _, change := range changes {
				change(t, home)
			}
		}
	}
	for name, c := range map[string]struct {
		change   func(*testing.T, string)
		says     []string // what read_error names; none means all was read
		grant    bool     // it says to grant Full Disk Access
		uploaded int
	}{
		"one browser refused":        {refuse(chrome), []string{"chrome:", chrome}, true, 4},
		"one browser's file refused": {refuse(safariMain), []string{"safari/Default:", safariMain}, true, 8},
		"every browser refused": {all(refuse(chrome), refuse(brave), refuse(safariMain)),
			[]string{"chrome:", "brave:", "safari/Default:"}, true, 0},
		"one profile's folder refused": {refuse(chrome + "/Profile 1"), []string{"chrome/Profile 1:"}, true, 10},
		"safari's folder refused":      {refuse("Library/Safari"), []string{"safari/Default:", "Library/Safari/Profiles"}, true, 8},
		"one profile damaged": {func(t *testing.T, home string) {
			t.Helper()
			if err := os.WriteFile(filepath.Join(home, chrome, "Profile 1", "History"), []byte("not a database, only text"), 0o644); err != nil {
				t.Fatal(err)
			}
		}, []string{"chrome/Profile 1:"}, false, 10},
		"a browser not installed": {func(t *testing.T, home string) {
			t.Helper()
			if err := os.RemoveAll(filepath.Join(home, brave)); err != nil {
				t.Fatal(err)
			}
		}, nil, false, 10},
	} {
		t.Run(name, func(t *testing.T) {
			env, args, home := cliSetup(t)
			c.change(t, home)
			app := testfixtures.NewFakeApp(t)
			cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
			code, _, errOut := runCLI(t, args, env, cfg)
			if wantCode := min(len(c.says), 1); code != wantCode {
				t.Fatalf("code = %d, want %d: %s", code, wantCode, errOut)
			}
			if got := len(byKey(uploadedRecords(app))); got != c.uploaded {
				t.Fatalf("uploaded %d visits, want %d", got, c.uploaded)
			}
			seen := observations(app)
			if len(seen) != 1 {
				t.Fatalf("observations = %v", seen)
			}
			readError := seen[0]["read_error"].(string)
			if (readError != "") != (len(c.says) > 0) || strings.Contains(readError, "Full Disk Access") != c.grant {
				t.Fatalf("read error = %q", readError)
			}
			for _, want := range c.says {
				if !strings.Contains(readError, want) {
					t.Fatalf("read error = %q, want it to name %q", readError, want)
				}
			}
			if (seen[0]["upstream_newest_at"] == "") != (c.uploaded == 0) {
				t.Fatalf("newest = %v with %d visits read", seen[0]["upstream_newest_at"], c.uploaded)
			}

			if !c.grant {
				return
			}
			for _, path := range []string{chrome, chrome + "/Profile 1", brave, "Library/Safari", safariMain} {
				if err := os.Chmod(filepath.Join(home, path), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			if code, _, errOut := runCLI(t, args, env, cfg); code != 0 {
				t.Fatalf("after the grant: code = %d: %s", code, errOut)
			}
			granted := observations(app)[1]
			if granted["read_error"] != "" || granted["upstream_newest_at"] == "" || len(byKey(uploadedRecords(app))) != 11 {
				t.Fatalf("after the grant: %v", granted)
			}
		})
	}
}

// A run the network guard or --limit stops still looks at every profile: a
// look that skipped the refused one would clear its refusal, and one that
// skipped a readable one would report too old a newest visit.
func TestARunThatStopsEarlyStillLooksAtEveryProfile(t *testing.T) {
	t.Parallel()
	if os.Geteuid() == 0 {
		t.Skip("root reads a mode-000 file")
	}
	for name, stop := range map[string]struct {
		limit    int
		guard    string
		uploaded int
	}{
		"guard deferred it":         {0, "metered network", 0},
		"limit ran out":             {1, "", 1},
		"limit ran out at the last": {7, "", 7},
	} {
		for _, refused := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, refused=%t", name, refused), func(t *testing.T) {
				home := fakeHome(t)
				safari := filepath.Join(home, "Library/Safari/History.db")
				if refused {
					if err := os.Chmod(safari, 0); err != nil {
						t.Fatal(err)
					}
				}
				state, err := OpenState(filepath.Join(t.TempDir(), "state.sqlite"), "owner@example.com", "testmac")
				if err != nil {
					t.Fatal(err)
				}
				defer state.Close()
				var observed []ingestclient.SourceObservation
				client := &dryRunUploader{out: &bytes.Buffer{}}
				summary, err := (&Runner{
					Account: "owner@example.com", Device: "testmac", Home: home, Client: client, State: state,
					Logger: &common.RecordingLogger{}, Limit: stop.limit,
					BeforeUploadCheck: func() string { return stop.guard },
					Observe: func(o ingestclient.SourceObservation) (map[string]any, error) {
						observed = append(observed, o)
						return nil, nil
					},
				}).Sync()
				if refused != errors.Is(err, ErrProfilesFailed) || summary.VisitsUploaded != stop.uploaded || summary.Deferred != (stop.guard != "") {
					t.Fatalf("summary = %+v, err = %v", summary, err)
				}
				if len(observed) != 1 {
					t.Fatalf("observed = %+v", observed)
				}
				if refused {
					if !strings.Contains(observed[0].ReadError, "safari/Default:") || !strings.Contains(observed[0].ReadError, "Full Disk Access") {
						t.Fatalf("read error = %q", observed[0].ReadError)
					}
				} else if observed[0].ReadError != "" || observed[0].NewestID != "safari/Default/3" {
					t.Fatalf("observed = %+v, want Safari's visit, the newest of all", observed[0])
				}
				// Looking is not uploading: a profile the run never reached keeps no mark.
				if mark, err := state.Mark("safari", "Default"); err != nil || mark != (Mark{}) {
					t.Fatalf("safari mark = %+v (%v)", mark, err)
				}
			})
		}
	}
}

type refusingUploader struct{}

func (*refusingUploader) UploadBrowserHistoryBatch([]byte, string) (ingestclient.StoredObject, error) {
	return ingestclient.StoredObject{}, errors.New("the app answered 503")
}

// A batch the app refused fails the run, but the history itself was read: the
// newest visit is observed, and it has not landed.
func TestAFailedUploadIsNotReportedAsAFailedRead(t *testing.T) {
	t.Parallel()
	var observed []ingestclient.SourceObservation
	_, err := (&Runner{
		Account: "owner@example.com", Device: "testmac", Home: fakeHome(t), Client: &refusingUploader{},
		Logger: &common.RecordingLogger{},
		Observe: func(o ingestclient.SourceObservation) (map[string]any, error) {
			observed = append(observed, o)
			return nil, nil
		},
	}).Sync()
	if !errors.Is(err, ErrProfilesFailed) || !strings.Contains(err.Error(), "503") {
		t.Fatalf("err = %v", err)
	}
	if len(observed) != 1 || observed[0].ReadError != "" || observed[0].NewestID != "safari/Default/3" {
		t.Fatalf("observed = %+v", observed)
	}
}
