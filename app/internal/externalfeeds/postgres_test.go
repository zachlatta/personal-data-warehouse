package externalfeeds

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/warehouse"
)

func TestPostgresProjectionCursor(t *testing.T) {
	url := os.Getenv("PDW_EXTERNAL_FEED_TEST_URL")
	if url == "" {
		t.Skip("disposable warehouse required")
	}
	store, err := NewPostgresStore(url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.db.SetMaxOpenConns(1)
	// This test exercises the projection itself, so every poll refreshes.
	store.refreshEvery = 0
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	// Postgres sets a tuple's hint bits only once its commit is flushed, so the
	// test cluster's synchronous_commit=off would leave them for a later read.
	exec(`SET synchronous_commit=on`)
	exec(`CREATE TEMP TABLE feed_source(item_key text PRIMARY KEY,recorded_at timestamptz DEFAULT now(),payload_json text,ready boolean DEFAULT true)`)
	exec(`INSERT INTO feed_source(item_key,payload_json) VALUES ('b','{"id":"b"}'),('c','{"id":"c"}')`)
	feed := All()[0]
	feed.SourceSQL = `SELECT item_key,recorded_at,payload_json FROM pg_temp.feed_source WHERE ready AND recorded_at>=now()-interval '48 hours'`
	rows, cursor, more, err := store.Page(ctx, feed, 0, 1)
	if err != nil || len(rows) != 1 || !more {
		t.Fatalf("first page %v %v", rows, err)
	}
	seen := map[string]bool{rows[0]["id"].(string): true}
	// A late/backdated item sorting BEFORE the already-delivered item must
	// still arrive after the watermark, rather than disappear behind it.
	exec(`INSERT INTO feed_source(item_key,recorded_at,payload_json) VALUES ('a',now()-interval '2 hours','{"id":"a"}')`)
	for {
		rows, cursor, more, err = store.Page(ctx, feed, cursor, 1)
		if err != nil {
			t.Fatal(err)
		}
		for _, row := range rows {
			seen[row["id"].(string)] = true
		}
		if !more {
			break
		}
	}
	if len(seen) != 3 {
		t.Fatalf("missed an arrival: %v", seen)
	}
	// An unchanged poll must not create a new delivery or write row versions.
	var before string
	var sequenceBefore, sequenceAfter int64
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT last_value FROM @external_feed_seq`)).Scan(&sequenceBefore); err != nil {
		t.Fatal(err)
	}
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT xmin::text || '/' || xmax::text FROM @external_feed_items WHERE item_key='b'`)).Scan(&before); err != nil {
		t.Fatal(err)
	}
	rows, next, _, err := store.Page(ctx, feed, cursor, 10)
	if err != nil || len(rows) != 0 || next != cursor {
		t.Fatalf("unchanged poll %v %v", rows, err)
	}
	var after string
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT xmin::text || '/' || xmax::text FROM @external_feed_items WHERE item_key='b'`)).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatal("unchanged projection wrote or locked a tuple")
	}
	if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT last_value FROM @external_feed_seq`)).Scan(&sequenceAfter); err != nil {
		t.Fatal(err)
	}
	if sequenceBefore != sequenceAfter {
		t.Fatal("idle poll allocated sequence values")
	}
	// Settle hint bits first: with data checksums on, the first read to set one
	// after a checkpoint logs WAL, and parallel tests checkpoint this cluster.
	exec(warehouse.ExpandRelations(`VACUUM @external_feed_items`))
	// EXPLAIN's WAL accounting isolates this statement from other test workers.
	var plan []byte
	if err := store.db.QueryRowContext(ctx, "EXPLAIN (ANALYZE,WAL,FORMAT JSON) "+refreshSQL(feed.SourceSQL), feed.Scope, warehouse.SQLRelation("external_feed_seq")).Scan(&plan); err != nil {
		t.Fatal(err)
	}
	var nodes any
	if err := json.Unmarshal(plan, &nodes); err != nil {
		t.Fatal(err)
	}
	var checkWAL func(any)
	checkWAL = func(v any) {
		switch n := v.(type) {
		case map[string]any:
			for key, value := range n {
				if (key == "WAL Records" || key == "WAL Bytes") && value.(float64) != 0 {
					t.Fatalf("idle refresh wrote WAL: %s", plan)
				}
				checkWAL(value)
			}
		case []any:
			for _, child := range n {
				checkWAL(child)
			}
		}
	}
	checkWAL(nodes)
	// Re-transcription hides the stored enrichment until it is ready again.
	exec(`UPDATE feed_source SET ready=false WHERE item_key='b'`)
	rows, _, _, err = store.Page(ctx, feed, 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if row["id"] == "b" {
			t.Fatal("stale projection served")
		}
	}
	exec(`UPDATE feed_source SET ready=true,payload_json='{"id":"b","transcript":"new"}' WHERE item_key='b'`)
	rows, _, _, err = store.Page(ctx, feed, cursor, 10)
	if err != nil || len(rows) != 1 || rows[0]["transcript"] != "new" {
		t.Fatalf("re-enriched memo %v %v", rows, err)
	}
	t.Run("overlapping refresh waits before allocating arrivals", func(t *testing.T) {
		probe := feed
		probe.SourceSQL = `SELECT 'probe'::text AS item_key, now() AS recorded_at, '{"id":"probe"}'::text AS payload_json`
		// A separate pool models an earlier poll on another app instance. The
		// existing store has only one connection, so sharing it would test pool
		// contention rather than the database advisory lock.
		earlier, err := NewPostgresStore(url)
		if err != nil {
			t.Fatal(err)
		}
		defer earlier.Close()
		tx, err := earlier.db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, warehouse.SQLRelation("external_feed_items")); err != nil {
			t.Fatal(err)
		}
		if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT last_value FROM @external_feed_seq`)).Scan(&sequenceBefore); err != nil {
			t.Fatal(err)
		}
		blocked, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
		defer cancel()
		_, _, _, err = store.Page(blocked, probe, cursor, 10)
		if err == nil || blocked.Err() != context.DeadlineExceeded {
			t.Fatalf("overlapping refresh did not wait for the earlier transaction: %v", err)
		}
		if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT last_value FROM @external_feed_seq`)).Scan(&sequenceAfter); err != nil {
			t.Fatal(err)
		}
		if sequenceAfter != sequenceBefore {
			t.Fatal("blocked refresh allocated arrivals before obtaining the lock")
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		rows, _, _, err := store.Page(ctx, probe, cursor, 10)
		if err != nil || len(rows) != 1 || rows[0]["id"] != "probe" {
			t.Fatalf("refresh did not recover after lock release: %v %v", rows, err)
		}
	})
}

// The projection runs at most once per refresh interval; between refreshes a
// poll reads the stored items, so it neither re-projects nor writes. Expiry
// then delivers arrivals and applies deletions: tombstones and items that left
// the window, neither of which any source timestamp would announce.
func TestPostgresRefreshIsRateLimited(t *testing.T) {
	url := os.Getenv("PDW_EXTERNAL_FEED_TEST_URL")
	if url == "" {
		t.Skip("disposable warehouse required")
	}
	store, err := NewPostgresStore(url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.db.SetMaxOpenConns(1)
	if store.refreshEvery != DefaultRefreshInterval || DefaultRefreshInterval < 15*time.Second || DefaultRefreshInterval > 30*time.Second {
		t.Fatalf("refresh interval %v outside 15-30 s", store.refreshEvery)
	}
	clock := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	store.now = func() time.Time { return clock }
	ctx := context.Background()
	exec := func(q string) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	ids := func(rows []map[string]any) []string {
		out := []string{}
		for _, row := range rows {
			out = append(out, row["id"].(string))
		}
		slices.Sort(out)
		return out
	}
	page := func(since uint64) ([]string, uint64) {
		t.Helper()
		rows, next, _, err := store.Page(ctx, feed(t), since, 100)
		if err != nil {
			t.Fatal(err)
		}
		return ids(rows), next
	}
	sequence := func() int64 {
		t.Helper()
		var n int64
		if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT last_value FROM @external_feed_seq`)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	exec(`CREATE TEMP TABLE ttl_source(item_key text PRIMARY KEY,recorded_at timestamptz DEFAULT now(),payload_json text,ready boolean DEFAULT true)`)
	exec(`INSERT INTO ttl_source(item_key,payload_json) VALUES ('a','{"id":"a"}'),('b','{"id":"b"}')`)
	got, cursor := page(0)
	if !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("first poll %v", got)
	}

	// Inside the interval: an arrival, a tombstone and an item leaving the
	// window are all invisible, and the poll allocates nothing.
	exec(`INSERT INTO ttl_source(item_key,payload_json) VALUES ('c','{"id":"c"}')`)
	exec(`UPDATE ttl_source SET ready=false WHERE item_key='a'`)
	exec(`UPDATE ttl_source SET recorded_at=now()-interval '49 hours' WHERE item_key='b'`)
	before := sequence()
	clock = clock.Add(DefaultRefreshInterval - time.Second)
	if got, next := page(cursor); len(got) != 0 || next != cursor {
		t.Fatalf("poll inside the interval re-projected: %v", got)
	}
	if got, _ := page(0); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("stored projection not served between refreshes: %v", got)
	}
	if sequence() != before {
		t.Fatal("poll inside the interval allocated arrivals")
	}

	// At expiry the refresh delivers the arrival and drops both deletions.
	clock = clock.Add(time.Second)
	if got, _ := page(cursor); !slices.Equal(got, []string{"c"}) {
		t.Fatalf("arrival after expiry %v", got)
	}
	if got, _ := page(0); !slices.Equal(got, []string{"c"}) {
		t.Fatalf("tombstoned and aged-out items survived the refresh: %v", got)
	}

	// A failed refresh is not recorded: the next poll retries at once rather
	// than serving a stale projection for a whole interval.
	clock = clock.Add(DefaultRefreshInterval)
	exec(`ALTER TABLE ttl_source RENAME TO ttl_source_away`)
	if _, _, _, err := store.Page(ctx, feed(t), 0, 100); err == nil {
		t.Fatal("refresh against a missing source succeeded")
	}
	exec(`ALTER TABLE ttl_source_away RENAME TO ttl_source`)
	exec(`INSERT INTO ttl_source(item_key,payload_json) VALUES ('d','{"id":"d"}')`)
	if got, _ := page(0); !slices.Equal(got, []string{"c", "d"}) {
		t.Fatalf("retry after a failed refresh %v", got)
	}
}

func feed(t *testing.T) Definition {
	t.Helper()
	f := All()[0]
	f.SourceSQL = `SELECT item_key,recorded_at,payload_json FROM pg_temp.ttl_source WHERE ready AND recorded_at>=now()-interval '48 hours'`
	return f
}

// A one-speaker memo is delivered from its raw transcript, then once more, at
// a higher cursor, when its enrichment is stored. The consumer here keeps one
// receipt per recording, as Intelligence does, so it starts one run whichever
// delivery it sees first and however often the recording is transcribed again.
func TestPostgresOneSpeakerMemoArrivesEarlyThenRevised(t *testing.T) {
	url := os.Getenv("PDW_EXTERNAL_FEED_TEST_URL")
	if url == "" {
		t.Skip("disposable warehouse required")
	}
	store, err := NewPostgresStore(url)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	store.refreshEvery = 0
	ctx := context.Background()
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := store.db.ExecContext(ctx, warehouse.ExpandRelations(q), args...); err != nil {
			t.Fatal(err)
		}
	}
	feed := All()[0]
	var cursor uint64
	receipts, runs := map[string]bool{}, 0
	poll := func() []map[string]any {
		t.Helper()
		rows, next, more, err := store.Page(ctx, feed, cursor, 100)
		if err != nil || more {
			t.Fatalf("poll: %v, more %v", err, more)
		}
		if (len(rows) > 0) != (next > cursor) {
			t.Fatalf("%d rows moved the cursor from %d to %d", len(rows), cursor, next)
		}
		cursor = next
		for _, row := range rows {
			key := fmt.Sprint(row["source"], "/", row["account"], "/", row["recording_id"])
			if !receipts[key] {
				receipts[key] = true
				runs++
			}
		}
		return rows
	}
	expect := func(step, title, transcript string, enriched bool) {
		t.Helper()
		rows := poll()
		if len(rows) != 1 {
			t.Fatalf("%s: %d deliveries, want 1", step, len(rows))
		}
		row := rows[0]
		if row["recording_id"] != "memo" || row["title"] != title || row["transcript"] != transcript || (row["enriched_at"] != nil) != enriched || (row["summary"] != nil) != enriched {
			t.Fatalf("%s: delivered %v", step, row)
		}
		if again := poll(); len(again) != 0 {
			t.Fatalf("%s: delivered twice: %v", step, again)
		}
	}
	silent := func(step string) {
		t.Helper()
		if rows := poll(); len(rows) != 0 {
			t.Fatalf("%s: delivered %v", step, rows)
		}
	}
	stored := func() (key string) {
		t.Helper()
		if err := store.db.QueryRowContext(ctx, warehouse.ExpandRelations(`SELECT COALESCE(string_agg(item_key,'|'),'') FROM @external_feed_items`)).Scan(&key); err != nil {
			t.Fatal(err)
		}
		return key
	}
	transcribe := func(id, text string, minutesAgo int) {
		t.Helper()
		exec(`INSERT INTO @apple_voice_memos_transcription_runs(source,account,recording_id,provider,provider_transcript_id,content_sha256,status,transcript_text,requested_at,completed_at)
 VALUES('google_recorder','owner','memo','assemblyai',$1,'sha','completed',$2,now(),now()-make_interval(mins=>$3))
 ON CONFLICT(source,account,recording_id,provider) DO UPDATE SET provider_transcript_id=EXCLUDED.provider_transcript_id,transcript_text=EXCLUDED.transcript_text,completed_at=EXCLUDED.completed_at`, id, text, minutesAgo)
	}
	label := func(id string, speakers ...string) {
		t.Helper()
		exec(`DELETE FROM @apple_voice_memos_transcript_segments`)
		for i, speaker := range speakers {
			exec(`INSERT INTO @apple_voice_memos_transcript_segments(source,account,recording_id,provider,provider_transcript_id,segment_index,speaker_label,text)
 VALUES('google_recorder','owner','memo','assemblyai',$1,$2,$3,'words')`, id, i, speaker)
		}
	}
	enrich := func(title, text string, minutesAgo int) {
		t.Helper()
		exec(`INSERT INTO @apple_voice_memos_enrichments(source,account,recording_id,provider,model,prompt_version,content_sha256,status,title,summary,transcript,created_at)
 VALUES('google_recorder','owner','memo','agent','m','v1','sha','completed',$1,'Summary',$2,now()-make_interval(mins=>$3))
 ON CONFLICT(source,account,recording_id,provider,model,prompt_version) DO UPDATE SET title=EXCLUDED.title,transcript=EXCLUDED.transcript,created_at=EXCLUDED.created_at`, title, text, minutesAgo)
	}

	exec(`INSERT INTO @google_recorder_recordings(account,recording_id,title,filename,content_sha256,size_bytes,recorded_at,ingested_at)
 VALUES('owner','memo','Quick note','memo.m4a','sha',1,now()-interval '1 hour',now()-interval '1 hour')`)
	silent("no transcript yet")
	transcribe("t1", "raw words", 50)
	silent("run stored, speaker labels not yet")
	label("t1", "A", "A")
	expect("one speaker", "Quick note", "raw words", false)
	key := stored()
	enrich("AI title", "clean words", 40)
	expect("enriched", "AI title", "clean words", true)
	if stored() != key {
		t.Fatalf("enrichment changed the item key from %s to %s", key, stored())
	}

	// Transcribed again with one speaker: the same two deliveries.
	transcribe("t2", "new raw words", 30)
	silent("new run stored, its speaker labels not yet")
	label("t2", "A")
	expect("transcribed again", "Quick note", "new raw words", false)
	enrich("AI title 2", "new clean words", 20)
	expect("enriched again", "AI title 2", "new clean words", true)

	// Transcribed again as a conversation: only the enriched delivery.
	transcribe("t3", "raw talk", 10)
	label("t3", "A", "B")
	silent("two speakers")
	enrich("AI title 3", "clean talk", 5)
	expect("conversation enriched", "AI title 3", "clean talk", true)

	if stored() != key || runs != 1 {
		t.Fatalf("five deliveries of %s (now %s) started %d runs, want 1", key, stored(), runs)
	}
}
