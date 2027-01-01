package query

import (
	"context"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

// The catalog's schema and relation comments are published as real Postgres
// comments and were rendered by nothing. schema_overview is the surface 43% of
// agent sessions open with, and 18% open by naming a relation that does not
// exist, so these tests pin that the guidance now reaches the caller — and,
// just as importantly, that it stays selective enough to afford.

func renderTestOverview(t *testing.T) string {
	t.Helper()
	tables := make([]tableRef, 0, len(warehouse.Objects))
	for _, obj := range warehouse.Objects {
		if obj.IsRelation() && obj.Discoverable {
			tables = append(tables, tableRef{Schema: obj.Schema, Name: obj.Name})
		}
	}
	if len(tables) == 0 {
		t.Fatal("catalog exposes no discoverable relations")
	}
	svc := &Service{}
	return svc.renderOverview("pdw", tables, map[string]*relationFacts{}, "", true)
}

func TestOverviewMarksTheEntryPointAndNotItsDrillDowns(t *testing.T) {
	t.Parallel()
	// The distinction this marker exists to draw. marts_photos.files is named
	// by the schema comment too, but as a description, not a nomination —
	// marking it would erase the signal.
	if !entryPointRelations["marts_photos.photos"] {
		t.Fatal("marts_photos.photos is the entry point and must be marked")
	}
	for _, drillDown := range []string{"marts_photos.files", "marts_photos.canonical_renditions"} {
		if entryPointRelations[drillDown] {
			t.Fatalf("%s is a drill-down, not an entry point", drillDown)
		}
	}
	if !entryPointRelations["timeline.events"] {
		t.Fatal("timeline.events is THE entry point and must be marked")
	}

	overview := renderTestOverview(t)
	if !strings.Contains(overview, "→ marts_photos.photos") {
		t.Fatalf("entry point is not marked in the rendered overview")
	}
	if strings.Contains(overview, "→ marts_photos.files") {
		t.Fatalf("drill-down was marked as an entry point")
	}

	// Every marked relation must really exist, or the marker sends a caller at
	// a name that 42P01s — the exact failure this whole change is fixing.
	known := map[string]bool{}
	for _, obj := range warehouse.Objects {
		if obj.IsRelation() {
			known[obj.Schema+"."+obj.Name] = true
		}
	}
	for display := range entryPointRelations {
		if !known[display] {
			t.Fatalf("entry point %q is not a relation in the catalog", display)
		}
	}
}

func TestOverviewRendersSchemaAndRelationGuidance(t *testing.T) {
	t.Parallel()
	overview := renderTestOverview(t)
	// The schema's own headline, naming where to start.
	if !strings.Contains(overview, "Start with marts_photos.photos") {
		t.Fatal("schema headline is missing from the overview")
	}
	// A relation's own description, which is what tells .photos from .files.
	if !strings.Contains(overview, "Every rendition from every photo source") {
		t.Fatal("relation guidance is missing from the overview")
	}
	// The trap that a caller answering a cost-basis question needs before they
	// pick the relation, not after they quote a wrong number.
	if !strings.Contains(overview, "Plaid's lookback is a hard 730 days") {
		t.Fatal("marts_finance.investment_transactions must carry its lookback warning")
	}
	// And the legend that explains the two new line shapes.
	if !strings.Contains(overview, "READING THE LISTING") {
		t.Fatal("the overview must explain its own markers")
	}
}

func TestOverviewSkipsBoilerplateSchemaHeadlines(t *testing.T) {
	t.Parallel()
	// The 21 base_* and 6 generic derived_* comments are one templated
	// sentence with the source name substituted. The preamble's layer table
	// already says it; printing it 27 more times costs ~3.2KB to say nothing.
	for _, schema := range []string{"base_slack", "base_gmail", "derived_photos", "derived_finance"} {
		if _, ok := schemaHeadlines[schema]; ok {
			t.Fatalf("%s carries a boilerplate comment and must not spend budget on it", schema)
		}
	}
	for _, schema := range []string{"marts_photos", "marts_finance", "derived_search"} {
		if _, ok := schemaHeadlines[schema]; !ok {
			t.Fatalf("%s names a specific relation and must be rendered", schema)
		}
	}
	overview := renderTestOverview(t)
	if strings.Contains(overview, "Faithful slack source data") {
		t.Fatal("boilerplate base_* comment leaked into the overview")
	}
}

// TestOverviewGuidanceStaysWithinBudget is the guard on the constraint that
// shaped the whole rendering. The overview is the required first call and every
// agent pays for it; the previous full-column dump was ~61KB and callers lost
// it. Guidance is worth real tokens, but not unbounded ones.
func TestOverviewGuidanceStaysWithinBudget(t *testing.T) {
	t.Parallel()
	overview := renderTestOverview(t)
	guidance := 0
	for _, line := range strings.Split(overview, "\n") {
		if strings.HasPrefix(line, "#   ") || strings.HasPrefix(line, "      ") {
			guidance += len(line) + 1
		}
	}
	// 8000 held until 2026-08-27, when two START HERE relations were added
	// (marts_files.attachments, marts_ops.timeline_priority_mix) and one
	// schema line with them. Each is a headline agents need on the first call;
	// the budget moves for those, not for prose.
	//
	// 8600 held for the rest of that day and was crossed by 869103b, which
	// added marts_ops.search_benchmark — the C8 row that makes retrieval
	// quality a measured fact rather than a doc line. marts_ops.agent_usage
	// (C3) and marts_ops.pgbackrest_health (C10) landed in the same window.
	// Those are contract surfaces, so the budget moves; 8800 leaves room for
	// one more and not for prose.
	//
	// 8800 held until 2026-09-13, when the hacker_news source landed with its
	// own START HERE relation (base_hacker_news.items). HEAD sat at 8788, so
	// any new entry point crossed it; the source's other comments were cut to
	// one trap line first. 9000 leaves room for one more entry point, not prose.
	//
	// 9000 held until 2026-09-27, when the simplefin source landed with
	// marts_ops.simplefin_account_health — the C11 row that says which ledger
	// account each SimpleFIN account reconciled onto beside Plaid's, which is
	// the one fact that keeps a second provider from doubling net worth. Its
	// base tables carry one sign-trap line each and holdings none. 9200
	// leaves room for one more contract surface, not prose.
	//
	// 9200 held until 2026-10-11, when WHOOP Healthspan landed: four base
	// tables (healthspan weeks and contributors, lab results, coach messages)
	// and three marts_health views over them, the read interface for "what is
	// driving my WHOOP Age up". Their first sentences were cut to a few words
	// each (9962 -> 9458) before the cap moved; the detail lives after the
	// first period, which only describe_table renders. 9500 is that and no more.
	//
	// 9500 held until 2026-10-14, when seven marts_health views over the WHOOP
	// documents landed (Strength Trainer sets and PRs, Strain Coach targets,
	// Health Monitor, stress, trend points, GPS routes), the read interface
	// that replaced walking raw JSON. Their first sentences are two or three
	// words each (10204 -> 9625). 9700 is that and no more.
	//
	// 9700 held until later on 2026-10-14, when the github and browser_history
	// sources landed the same day, each with one START HERE relation
	// (base_github.issues, base_browser_history.visits) whose rendered line is
	// a few words. 9750 is those two entry points and no more.
	//
	// 9750 held until 2026-10-20, when marts_voice_memos.sessions landed (back-
	// to-back recordings an agent judged one event, merged) with its two
	// derived tables. Their first sentences are two or three words each
	// (10094 -> 9816). 9850 is that and no more.
	//
	// 9850 held until later on 2026-10-20, when the Feed tab module landed with four
	// relations (base_feed.items/events, marts_feed.item_engagement and
	// source_engagement) whose rendered lines were cut to two or three words
	// each, plus the marts_feed schema line that names its entry relation
	// (test_every_marts_schema_names_its_entry_point_relation): 9816 -> 9959.
	// 9960 is those five lines and no more.
	//
	// 9960 held until later the same evening, when base_feed.item_versions
	// (every past version of a card; its rendered line is "Card history.")
	// landed with feed versioning: 9979. 9980 is that line and no more.
	//
	// 9980 held until 2026-10-21, when marts_feed.sessions (one row per
	// sitting: when and why he opened the feed, how he moved through it)
	// landed; its rendered line is "Per sitting.": 9998. 10000 is that line
	// and no more.
	//
	// 10000 held until 2026-10-22, when the screen timelapse source landed:
	// the base_screen_timelapse schema line ("Screen timelapse.") and its two
	// raw tables ("START HERE for screens.", "Accessibility trees."): 10055.
	// 10060 is those three lines and no more.
	//
	// 2026-10-23: Google Recorder on the Pixel, the phone that replaced the
	// iPhone, added the base_google_recorder schema line ("Pixel voice
	// memos.") and its raw table ("Pixel recordings."): 10079. 10080 is those
	// two lines and no more.
	//
	// 2026-10-24: marts_screen_timelapse.active_screens, what was on a screen
	// in the frames where a device was in use, added the marts_screen_timelapse
	// schema line naming it and two relation lines ("Screens in use.", "Frame
	// readings."): 10193. 10200 is those three lines and no more.
	//
	// 2026-10-24: Android notifications from the Pixel added the
	// base_android_notifications schema line ("Phone notifications.") and its
	// raw table ("START HERE for phone notifications."): 10235. 10240 is those
	// two lines and no more.
	//
	// 2026-10-24: texts from the Pixel added the base_android_messages schema
	// line ("Android texts.") and its raw table ("Android texts."): 10256.
	// 10260 is those two lines and no more.
	//
	// 2026-10-24: the files those texts carry added the
	// base_android_messages.attachments line ("Android text files."): 10282.
	// 10285 is that line and no more.
	//
	// 2026-10-24: Android screen time added the base_android_screen_time
	// schema line ("Android screen time.") and its two tables ("Android usage
	// events.", "START HERE for screen time."): 10344. 10345 is those three
	// lines and no more.
	//
	// 2026-10-28: marts_ops.agent_top_failures, each week's
	// failed agent calls by shape, added one relation line ("Failure
	// shapes."): 10356. 10360 is that line and no more.
	//
	// 2026-10-28: the answer benchmark added the marts_ops.answer_benchmark
	// line ("Answer benchmark."): 10386. 10386 is that line and no more.
	//
	// 2026-11-01: scans added the base_scans schema line ("Scans."): 10399.
	// 10399 is that line and no more.
	//
	// 2026-11-05: marts_android_screen_time.daily_usage, one row per real Android
	// bucket because the base table repeats a bucket per upload, added its schema
	// line and took "START HERE for screen time." from the base table, which now
	// reads "Raw, with repeats.": 10493. 10493 is that and no more.
	//
	// 2026-11-06: the resideo source added its schema line and the one trap in
	// base_resideo.thermostat_readings, that a row is a change and not a poll: 10530.
	// 10530 is that and no more.
	//
	// 2026-11-08: photos from the Pixel added the base_android_photos schema
	// line ("Pixel photos.") and its raw table ("Pixel photo files."): 10555.
	// 10555 is those two lines and no more.
	//
	// 2026-11-11: contract C11's marts_ops.source_upstream_health, each
	// source's own newest item against base_*, added one relation line
	// ("Source vs PDW."): 10576. 10576 is that line and no more.
	// BCR call recordings add a base schema, raw recording table and
	// inventory health view: 10662. 10662 is those lines and no more.
	//
	// 2026-11-19: marts_voice_memos.start_screenshots, the phone screen as a
	// Pixel memo started, added one relation line ("Phone screen at memo
	// start."): 10696. 10696 is that line and no more.
	//
	// 2026-11-23: marts_ops.mcp_connection_health, one row per proxied MCP
	// connection with its status and redacted cause, added one relation line
	// ("MCP connections."): 10719. 10719 is that line and no more.
	//
	// 2026-11-26: contract C2's marts_ops.screen_self_audit, the screen
	// timelapse checked against the self tier per channel, added one relation
	// line ("Screen vs self."): 10741. 10741 is that line and no more.
	//
	// 2026-11-27: the X source added the base_x schema line ("X (Twitter).")
	// and its two tables ("START HERE for X.", "Why a post is here."): 10791.
	// 10791 is those three lines and no more.
	//
	// 2026-11-28: X followers, follow/unfollow events, and notifications added
	// three base_x table lines ("X followers.", "Follow/unfollow events.",
	// "X interactions."): 10862.
	//
	// 2026-11-29: X per-person post engagements added one base_x table line
	// ("Per-person post engagements."): 10897. 10897 is that line and no more.
	//
	// 2026-11-28: X post count history added the base_x.post_metric_snapshots
	// line ("Post count curves.") and the marts_ops.x_post_engagement_coverage
	// line ("X repost coverage."): 10947. 10947 is those two lines and no more.
	//
	// 2026-11-29: the OpenWhoop source added the base_openwhoop schema line
	// ("OpenWhoop phone app.") and its three tables ("1 Hz heart rate.",
	// "App's day estimates.", "App's activities."): 11021. 11021 is those four
	// lines and no more.
	//
	// 2026-12-01: WHOOP Stress Monitor per-minute samples added
	// base_whoop_private.stress_samples ("Per-minute stress samples.") and
	// marts_health.stress_samples ("Per-minute stress."): 11066. 11066 is those
	// two lines and no more.
	//
	// 2026-12-01: the WHOOP Weekly Plan added marts_health.weekly_plan
	// ("WHOOP Weekly Plan.") and marts_health.weekly_plan_results ("Weekly
	// Plan verdict."): 11118. 11118 is those two lines and no more.
	//
	// 2026-12-02: OpenWhoop's Room schema 4 tables added base_openwhoop.raw_ble_frames
	// ("Undecoded strap frames.") and base_openwhoop.strap_events ("Strap and
	// link events."): 11177. 11177 is those two lines and no more.
	//
	// 2026-12-04: the Pixel's voicemails added the base_android_voicemails
	// schema line ("Phone voicemails."), its raw table ("Voicemails; read
	// marts_voice_memos.recordings.") and marts_ops.android_voicemails_health
	// ("Voicemail inventory vs landed."): 11267. 11267 is those three lines
	// and no more.
	//
	// 2026-12-14: the stored session roll-up behind marts_ai_conversations.sessions
	// added the derived_ai_conversations schema line ("Stored AI session
	// roll-up.") and its table ("Per-session roll-up; read
	// marts_ai_conversations.sessions."): 11332. 11332 is those two lines and
	// no more.
	// 2026-12-19: the cross-book contact lookup added marts_contacts.people
	// ("Start here to look someone up.") and marts_contacts.person_points
	// ("Who holds each email/phone."), 71 bytes; the contacts schema line and
	// marts_contacts.contacts ("One row per card.") gave back 9: 11394. 11394
	// is those two lines and no more.
	//
	// Intelligence bot ingest added base_intelligence ("Intelligence bots,
	// turns, messages and transcripts."), marts_ai_conversations.bot_turns
	// ("One row per Intelligence bot turn joined to its bot metadata and PDW
	// session.") and marts_ai_conversations.bot_session_coverage ("Per-bot PDW
	// transcript coverage and turns missing sessions past 2 hours."): 11556.
	//
	// The daily agent-usage figure added marts_ops.agent_usage_daily ("Agent
	// usage by day."): 11582. 11582 is that one line and no more.
	//
	// Intelligence Channels added marts_ai_conversations.bot_channel_messages
	// ("Intelligence Channels posts.") and .bot_channel_topics ("Channels
	// topics: state, decision."): 11657. 11657 is those two lines and no more.
	//
	// The record of browser account changes added marts_ops.browser_change_health
	// ("Browser changes recorded."): 11683, the real total.
	//
	// Notification coverage added marts_ops.notification_coverage
	// ("Coverage."): 11699. 11699 is that one line and no more.
	//
	// The strap's decoded sensor records added marts_health.strap_sensor_samples
	// ("Per-second motion, skin temperature, SpO2."), and base_openwhoop.raw_ble_frames
	// now reads "Raw strap frames.": 11742. 11742 is those two lines and no more.
	//
	// 2026-12-24: the WHOOP cloud audit added four marts_health views:
	// strain_contributors ("Daily steps and zone hours."), behavior_impacts
	// ("Behaviors vs recovery."), behavior_impact_days ("Behaviors named
	// daily.") and heart_rate_zones ("Zone limits."): 11853. 11853 is those
	// four lines and no more.
	//
	// One-second heart rate added base_whoop_private.heart_rate_seconds
	// ("WHOOP's 1 s heart rate."), its hour ledger ("Hours already judged.") and
	// marts_health.heart_rate_seconds ("Start here for heart rate, one row a
	// second."): 11962. 11962 is those three lines and no more.
	//
	// The Macs' screenshots added the base_mac_screenshots schema line ("Mac
	// screenshots.") and its raw table ("Mac screenshot files."): 11990. 11990
	// is those two lines and no more.
	//
	// The weekly comparison with Google's own counts added
	// marts_ops.google_reconciliation ("Google counts vs PDW."): 12015. 12015 is
	// that one line and no more.
	//
	// Claude Duet's routines ("Routines."), earlier versions ("Past wordings, by
	// kind.") and sub-agents ("Duet sub-agents."), after its older lines were
	// shortened: 12067. 12067 is those three lines and no more.
	if guidance > 12067 {
		t.Fatalf("catalog guidance renders %d bytes; keep it selective (cap 12067)", guidance)
	}
	if guidance < 3000 {
		t.Fatalf("catalog guidance renders only %d bytes; it is not reaching the caller", guidance)
	}
}

// TestDescribeTableCarriesTheFullRelationComment is the other half of the
// two-tier design: the overview prints a capped first sentence, and this is
// where the rest lives. Without it the truncation would be a loss rather than a
// pointer — and before this change the catalog's prose was rendered by neither.
func TestDescribeTableCarriesTheFullRelationComment(t *testing.T) {
	t.Parallel()
	const relation = "marts_photos.canonical_renditions"
	comment := relationHeadlines[relation]
	if comment == "" {
		t.Skipf("%s carries no catalog comment", relation)
	}
	runner := fakeRunner{results: map[string]RawResult{
		relationsNamedSQL("canonical_renditions"): {
			Columns: []string{"schema", "name"},
			Rows:    []map[string]any{{"schema": "marts_photos", "name": "canonical_renditions"}},
		},
		rowEstimateSQLFor("marts_photos", "canonical_renditions"): {Columns: []string{"row_estimate"}},
		indexSQLFor("marts_photos", "canonical_renditions"):       {Columns: []string{"def", "flag"}},
		describeColumnsSQL("marts_photos", "canonical_renditions"): {
			Columns: []string{"name", "type"},
			Rows:    []map[string]any{{"name": "photo_id", "type": "text"}},
		},
	}}
	svc := NewService(runner, Options{MaxRows: 5, MaxFieldChars: 100})

	csv := svc.DescribeTable(context.Background(), relation).Results[0].CSV

	// The whole comment must be present, unwrapped, including the part the
	// overview cut off.
	flat := strings.Join(strings.Fields(strings.ReplaceAll(csv, "#", " ")), " ")
	if !strings.Contains(flat, strings.Join(strings.Fields(comment), " ")) {
		t.Fatalf("describe_table dropped the catalog comment for %s:\n%s", relation, csv)
	}
	capped := capRunes(firstSentence(comment), overviewRelationCommentChars)
	if !strings.HasSuffix(capped, "…") {
		t.Fatalf("fixture no longer exercises truncation; pick a longer comment (%q)", capped)
	}
}

func TestOverviewRelationCommentIsCappedAndPointsAtDescribeTable(t *testing.T) {
	t.Parallel()
	// Truncation here is only safe because describe_table prints the rest, so
	// the cut is marked and the full text has somewhere to live.
	long := "Exactly one enrichable still per logical photo (the 1280px thumbnail), shaped for the shared file-enrichment runner. Not a general photo listing."
	got := capRunes(firstSentence(long), overviewRelationCommentChars)
	if !strings.HasSuffix(got, "…") {
		t.Fatalf("an over-long description must mark its cut: %q", got)
	}
	if len([]rune(got)) > overviewRelationCommentChars+1 {
		t.Fatalf("capped description is %d runes: %q", len([]rune(got)), got)
	}
	// A short comment is left exactly as the catalog wrote it.
	if got := capRunes(firstSentence("Start here for photos. One row per photo."), overviewRelationCommentChars); got != "Start here for photos." {
		t.Fatalf("short description was altered: %q", got)
	}
	// Em dashes are multi-byte; a byte-slice cut would corrupt them.
	dashes := strings.Repeat("a—b ", 60)
	if !strings.ContainsRune(capRunes(dashes, 40), '—') {
		t.Fatal("capRunes must not split multi-byte runes")
	}
}

// TestOverviewLayerListGivesTheTimelineFirstReadingOrder pins the SCHEMA
// LAYERS header to the same reading order every other surface teaches. The
// layers sort base → derived → marts → timeline, and until 2026-11-11 the header
// said that sort order "is also the order to reach for them" — base first, the
// opposite of the brief, the MCP instructions and the START HERE comments.
func TestOverviewLayerListGivesTheTimelineFirstReadingOrder(t *testing.T) {
	t.Parallel()
	overview := renderTestOverview(t)
	start := strings.Index(overview, "SCHEMA LAYERS")
	end := strings.Index(overview, "HOW TO USE THIS")
	if start < 0 || end < start {
		t.Fatalf("overview has no SCHEMA LAYERS block:\n%s", overview)
	}
	block := strings.ToLower(overview[start:end])
	for _, wrong := range []string{"order to reach for them", "also the order to"} {
		if strings.Contains(block, wrong) {
			t.Fatalf("SCHEMA LAYERS must not call the base-first sort order the reading order (%q):\n%s", wrong, block)
		}
	}
	const order = "read them timeline → marts_*/derived_* → base_*"
	if !strings.Contains(block, order) {
		t.Fatalf("SCHEMA LAYERS must state the reading order %q:\n%s", order, block)
	}
}
