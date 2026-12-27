package openwhoop

import (
	"database/sql"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

// Synthetic frames and events only: no real data from any strap.

// roomSchemaV4 is Room schema 4: v3 plus the raw frames the app does not turn
// into heart rate and the strap's link events.
const roomSchemaV4 = roomSchema + `
CREATE TABLE raw_ble_frames (id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, receivedAtMs INTEGER NOT NULL,
	strapTimeMs INTEGER, characteristic TEXT NOT NULL, packetType INTEGER NOT NULL,
	commandOrEvent INTEGER NOT NULL, parsedAs TEXT NOT NULL, payloadHex TEXT NOT NULL);
CREATE INDEX index_raw_ble_frames_receivedAtMs ON raw_ble_frames (receivedAtMs);
CREATE TABLE strap_events (id INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, timestampMs INTEGER NOT NULL,
	type TEXT NOT NULL, value INTEGER, detail TEXT);
CREATE INDEX index_strap_events_timestampMs ON strap_events (timestampMs);
`

// addFrames inserts n historical frames from `from`, one every step, each a
// distinct synthetic payload. A strap time an hour older than receipt, as
// after a history pull.
func addFrames(t *testing.T, db *sql.DB, from time.Time, n int, step time.Duration) {
	t.Helper()
	for i := 0; i < n; i++ {
		at := from.Add(time.Duration(i) * step)
		if _, err := db.Exec(`INSERT INTO raw_ble_frames (receivedAtMs, strapTimeMs, characteristic, packetType,
			commandOrEvent, parsedAs, payloadHex) VALUES (?, ?, 'fd4b0005', 47, 128, 'historical', ?)`,
			at.UnixMilli(), at.Add(-time.Hour).UnixMilli(), payloadHex(i)); err != nil {
			t.Fatal(err)
		}
	}
}

func payloadHex(i int) string {
	return strings.Repeat("0a", 3) + string("0123456789abcdef"[i%16]) + "f"
}

func addEvent(t *testing.T, db *sql.DB, at time.Time, kind string, value any, detail any) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO strap_events (timestampMs, type, value, detail) VALUES (?, ?, ?, ?)`,
		at.UnixMilli(), kind, value, detail); err != nil {
		t.Fatal(err)
	}
}

func recordTimes(envelopes []map[string]any, column string) []int64 {
	var out []int64
	for _, e := range envelopes {
		out = append(out, int64(e["record"].(map[string]any)[column].(float64)))
	}
	return out
}

func TestRawFramesAndStrapEventsFirstRunSendsEverythingThenOnlyTheOverlap(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchemaV4)
	start := now.Add(-2 * time.Hour)
	addFrames(t, db, start, 120, time.Minute)
	addEvent(t, db, start, "connected", nil, "AA:BB:CC:DD:EE:FF")
	addEvent(t, db, start.Add(30*time.Minute), "battery", 81, "strap_event")
	addEvent(t, db, start.Add(119*time.Minute), "wrist_off", nil, nil)
	statePath := filepath.Join(t.TempDir(), "state.json")

	first := &fakeUploader{}
	r := runner(path, statePath, first)
	r.BatchSize = 50
	summary, err := r.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.FramesSent != 120 || summary.StrapEventsSent != 3 || len(first.ofType(RecordRawBLEFrame)) != 120 {
		t.Fatalf("first run = %+v; want the whole of both tables", summary)
	}
	st, err := loadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	newestFrame := start.Add(119 * time.Minute).UnixMilli()
	if st.Cursors["raw_ble_frames"] != newestFrame || st.Cursors["strap_events"] != newestFrame {
		t.Fatalf("cursors = %v, want the newest of each table (%d)", st.Cursors, newestFrame)
	}

	// Two new frames and one event. The next run reads from ten minutes
	// before the newest sent: the app writes in batches every 10 s.
	addFrames(t, db, start.Add(120*time.Minute), 2, time.Minute)
	addEvent(t, db, start.Add(121*time.Minute), "wrist_on", nil, nil)
	second := &fakeUploader{}
	summary, err = runner(path, statePath, second).Sync()
	if err != nil {
		t.Fatal(err)
	}
	from := newestFrame - (10 * time.Minute).Milliseconds()
	frames := recordTimes(second.ofType(RecordRawBLEFrame), "receivedAtMs")
	if len(frames) != 13 || frames[0] != from || frames[len(frames)-1] != start.Add(121*time.Minute).UnixMilli() {
		t.Fatalf("second run frames = %v; want %d..the two new ones (13)", frames, from)
	}
	events := second.ofType(RecordStrapEvent)
	if got := recordTimes(events, "timestampMs"); len(got) != 2 || got[0] != newestFrame {
		t.Fatalf("second run events = %v; want the overlap's wrist_off and the new wrist_on", got)
	}
	if summary.FramesRead != 13 || summary.StrapEventsRead != 2 {
		t.Fatalf("second run = %+v", summary)
	}
}

func TestFramesSharingAMillisecondAreAllSentAcrossPages(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchemaV4)
	// A history pull can land many frames in one batched write.
	at := now.Add(-time.Minute)
	for i := 0; i < pageSize+7; i++ {
		if _, err := db.Exec(`INSERT INTO raw_ble_frames (receivedAtMs, strapTimeMs, characteristic, packetType,
			commandOrEvent, parsedAs, payloadHex) VALUES (?, NULL, 'fd4b0002', 36, 3, 'unknown', 'aa')`, at.UnixMilli()); err != nil {
			t.Fatal(err)
		}
	}
	client := &fakeUploader{}
	summary, err := runner(path, filepath.Join(t.TempDir(), "s.json"), client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	ids := map[float64]bool{}
	for _, e := range client.ofType(RecordRawBLEFrame) {
		ids[e["record"].(map[string]any)["id"].(float64)] = true
	}
	if summary.FramesSent != pageSize+7 || len(ids) != pageSize+7 {
		t.Fatalf("sent %d frames, %d distinct; want every one of %d", summary.FramesSent, len(ids), pageSize+7)
	}
}

func TestRawFrameRecordSendsThePayloadHexAsIsAndUnknownColumnsInRawJSON(t *testing.T) {
	t.Parallel()
	schema := strings.Replace(roomSchemaV4, "payloadHex TEXT NOT NULL);", "payloadHex TEXT NOT NULL, rssi INTEGER);", 1)
	path, db := openWhoopDB(t, schema)
	at := now.Add(-time.Minute).UnixMilli()
	if _, err := db.Exec(`INSERT INTO raw_ble_frames (receivedAtMs, strapTimeMs, characteristic, packetType,
		commandOrEvent, parsedAs, payloadHex, rssi) VALUES (?, NULL, 'fd4b0007', 48, 9, 'event', '00ff10ab', -61)`, at); err != nil {
		t.Fatal(err)
	}
	addEvent(t, db, now.Add(-time.Minute), "battery", 64, "battery_service")
	client := &fakeUploader{}
	if _, err := runner(path, filepath.Join(t.TempDir(), "s.json"), client).Sync(); err != nil {
		t.Fatal(err)
	}
	frames := client.ofType(RecordRawBLEFrame)
	if len(frames) != 1 {
		t.Fatalf("frames = %v", frames)
	}
	record := frames[0]["record"].(map[string]any)
	want := map[string]any{
		"id": 1.0, "receivedAtMs": float64(at), "strapTimeMs": nil, "characteristic": "fd4b0007",
		"packetType": 48.0, "commandOrEvent": 9.0, "parsedAs": "event", "payloadHex": "00ff10ab",
		"raw_json": map[string]any{"rssi": -61.0},
	}
	if !reflect.DeepEqual(record, want) {
		t.Fatalf("record = %v\nwant %v", record, want)
	}
	event := client.ofType(RecordStrapEvent)[0]["record"].(map[string]any)
	if event["type"] != "battery" || event["value"] != 64.0 || event["detail"] != "battery_service" {
		t.Fatalf("event = %v", event)
	}
}

func TestAnInterruptedFrameUploadResumesFromTheLastBatchSent(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchemaV4)
	start := now.Add(-5 * time.Hour)
	addFrames(t, db, start, 250, time.Minute)
	statePath := filepath.Join(t.TempDir(), "state.json")
	r := runner(path, statePath, &fakeUploader{failAfter: 2})
	r.BatchSize = 100
	if _, err := r.Sync(); err == nil {
		t.Fatal("want the third batch's upload error")
	}
	st, _ := loadState(statePath)
	if want := start.Add(199 * time.Minute).UnixMilli(); st.Cursors["raw_ble_frames"] != want {
		t.Fatalf("frame cursor after two batches = %d, want %d", st.Cursors["raw_ble_frames"], want)
	}
	client := &fakeUploader{}
	r = runner(path, statePath, client)
	r.BatchSize = 100
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	got := recordTimes(client.ofType(RecordRawBLEFrame), "receivedAtMs")
	if got[len(got)-1] != start.Add(249*time.Minute).UnixMilli() || len(got) != 61 {
		t.Fatalf("resumed run sent %d frames; want the last 50 plus the ten-minute overlap (61)", len(got))
	}
}

func TestADryRunReadsFramesButKeepsNoCursor(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchemaV4)
	addFrames(t, db, now.Add(-time.Hour), 3, time.Second)
	statePath := filepath.Join(t.TempDir(), "s.json")
	r := runner(path, statePath, &fakeUploader{})
	r.DryRun = true
	summary, err := r.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.FramesRead != 3 {
		t.Fatalf("summary = %+v", summary)
	}
	st, err := loadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Cursors) != 0 {
		t.Fatalf("dry run saved cursors %v; want none", st.Cursors)
	}
}
