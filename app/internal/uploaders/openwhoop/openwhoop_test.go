package openwhoop

import (
	"bytes"
	"compress/gzip"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Synthetic heart rate only: no real data from any phone.

type fakeUploader struct {
	batches [][]map[string]any
	// failAfter, when > 0, fails every batch after that many succeeded.
	failAfter int
}

func (f *fakeUploader) UploadOpenWhoopBatch(body []byte, exportedAt string) (ingestclient.StoredObject, error) {
	if f.failAfter > 0 && len(f.batches) >= f.failAfter {
		return ingestclient.StoredObject{}, errors.New("network down")
	}
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return ingestclient.StoredObject{}, err
	}
	raw, err := io.ReadAll(reader)
	if err != nil {
		return ingestclient.StoredObject{}, err
	}
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			return ingestclient.StoredObject{}, err
		}
		records = append(records, record)
	}
	f.batches = append(f.batches, records)
	return ingestclient.StoredObject{StorageKey: fmt.Sprintf("batch-%d", len(f.batches))}, nil
}

func (f *fakeUploader) all() []map[string]any {
	var out []map[string]any
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

func (f *fakeUploader) ofType(recordType string) []map[string]any {
	var out []map[string]any
	for _, e := range f.all() {
		if e["record_type"] == recordType {
			out = append(out, e)
		}
	}
	return out
}

func sampleTimes(envelopes []map[string]any) []int64 {
	var out []int64
	for _, e := range envelopes {
		if e["record_type"] == RecordHRSample {
			out = append(out, int64(e["record"].(map[string]any)["timestampMs"].(float64)))
		}
	}
	return out
}

var now = time.Date(2026, 11, 29, 23, 10, 0, 0, time.UTC)

const roomSchema = `
CREATE TABLE hr_samples (timestampMs INTEGER NOT NULL, bpm INTEGER NOT NULL, rrMs REAL,
	rrIntervalsCsv TEXT, source TEXT NOT NULL, PRIMARY KEY(timestampMs));
CREATE TABLE daily_cycles (cycleId TEXT NOT NULL, startMs INTEGER NOT NULL, endMs INTEGER,
	sleepStartMs INTEGER, sleepEndMs INTEGER, dayLabel TEXT NOT NULL, strain REAL NOT NULL,
	recoveryScore INTEGER, rhrBpm REAL, hrvMs REAL, sleepPerformancePct REAL, sleepEfficiencyPct REAL,
	sleepConsistencyPct REAL, sleepNeedMinutes REAL, asleepMinutes REAL, lightMinutes REAL,
	swsMinutes REAL, remMinutes REAL, awakeMinutes REAL, respiratoryRate REAL, spo2Pct REAL,
	skinTempC REAL, kilojoules REAL, avgHr INTEGER, maxHr INTEGER, source TEXT NOT NULL,
	PRIMARY KEY(cycleId));
CREATE TABLE activities (id TEXT NOT NULL, startMs INTEGER NOT NULL, endMs INTEGER NOT NULL,
	sportName TEXT NOT NULL, strain REAL NOT NULL, avgHr INTEGER NOT NULL, maxHr INTEGER NOT NULL,
	kilojoules REAL NOT NULL, z0Min REAL NOT NULL, z1Min REAL NOT NULL, z2Min REAL NOT NULL,
	z3Min REAL NOT NULL, z4Min REAL NOT NULL, z5Min REAL NOT NULL, isAutoDetected INTEGER NOT NULL,
	source TEXT NOT NULL, PRIMARY KEY(id));
CREATE TABLE room_master_table (id INTEGER PRIMARY KEY, identity_hash TEXT);
`

// openWhoopDB lays out the app's Room schema in WAL mode and keeps the
// writer open, the way the app keeps its database open, so the -wal and
// -shm files exist beside it.
func openWhoopDB(t *testing.T, schema string) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "open_whoop.db")
	db, err := common.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(schema); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); err != nil {
			t.Fatalf("fixture has no %s: %v", suffix, err)
		}
	}
	return path, db
}

func addSamples(t *testing.T, db *sql.DB, from time.Time, n int, step time.Duration) {
	t.Helper()
	for i := 0; i < n; i++ {
		at := from.Add(time.Duration(i) * step).UnixMilli()
		if _, err := db.Exec(`INSERT OR REPLACE INTO hr_samples VALUES (?, ?, ?, ?, 'ble')`,
			at, 60+i%20, 812.5, "805.00,812.50"); err != nil {
			t.Fatal(err)
		}
	}
}

func runner(path, statePath string, client Uploader) *Runner {
	return &Runner{
		DatabasePath: path,
		StatePath:    statePath,
		Account:      "zach@example.test",
		Device:       "test-phone",
		Client:       client,
		Logger:       common.NewWriterLogger(io.Discard),
		Now:          func() time.Time { return now },
	}
}

func TestDefersWhileTheAppHasNotOpenedItsDatabase(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	addSamples(t, db, now.Add(-time.Hour), 3, time.Second)
	// Closing the last connection checkpoints and removes -wal and -shm,
	// as when the app is not running.
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s still present after close: %v", suffix, err)
		}
	}
	client := &fakeUploader{}
	summary, err := runner(path, filepath.Join(t.TempDir(), "state.json"), client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if !summary.Deferred || len(client.batches) != 0 {
		t.Fatalf("summary = %+v, batches = %d; want a deferred run that sends nothing", summary, len(client.batches))
	}
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(path + suffix); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("the deferred run created %s: root must never create the app's WAL files", suffix)
		}
	}
}

func TestDefersWhenTheDatabaseDoesNotExist(t *testing.T) {
	t.Parallel()
	client := &fakeUploader{}
	summary, err := runner(filepath.Join(t.TempDir(), "open_whoop.db"), filepath.Join(t.TempDir(), "s.json"), client).Sync()
	if err != nil || !summary.Deferred || len(client.batches) != 0 {
		t.Fatalf("summary = %+v, err = %v", summary, err)
	}
}

func TestFirstRunSendsEverythingThenOnlyTheOverlap(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	start := now.Add(-2 * time.Hour).Truncate(10 * time.Minute)
	addSamples(t, db, start, 120, time.Minute) // one a minute for two hours
	statePath := filepath.Join(t.TempDir(), "state.json")

	first := &fakeUploader{}
	summary, err := runner(path, statePath, first).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.SamplesSent != 120 || len(sampleTimes(first.all())) != 120 {
		t.Fatalf("first run sent %d samples, want the whole table (120)", summary.SamplesSent)
	}
	newest := start.Add(119 * time.Minute).UnixMilli()
	st, err := loadState(statePath)
	if err != nil {
		t.Fatal(err)
	}
	if st.SamplesCursorMS != newest {
		t.Fatalf("cursor = %d, want the newest sample %d", st.SamplesCursorMS, newest)
	}

	// Two new samples. The next run reads from the start of the ten-minute
	// bucket ten minutes before the newest sent.
	addSamples(t, db, start.Add(120*time.Minute), 2, time.Minute)
	second := &fakeUploader{}
	summary, err = runner(path, statePath, second).Sync()
	if err != nil {
		t.Fatal(err)
	}
	from := ((newest - (10 * time.Minute).Milliseconds()) / bucketMS) * bucketMS
	got := sampleTimes(second.all())
	if len(got) == 0 || got[0] != from {
		t.Fatalf("second run starts at %v, want %d (bucket start ten minutes before the cursor)", got, from)
	}
	if got[len(got)-1] != start.Add(121*time.Minute).UnixMilli() {
		t.Fatalf("second run did not send the new samples: %v", got)
	}
	for _, ms := range got {
		if ms < from {
			t.Fatalf("second run re-sent %d, older than the overlap", ms)
		}
	}
	if summary.BucketsReread != 0 {
		t.Fatalf("buckets reread = %d, want 0 with nothing written into the past", summary.BucketsReread)
	}
}

func TestHistoryWrittenIntoThePastIsSentAgain(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	start := now.Add(-3 * time.Hour).Truncate(10 * time.Minute)
	addSamples(t, db, start, 30, 6*time.Minute)
	statePath := filepath.Join(t.TempDir(), "state.json")
	if _, err := runner(path, statePath, &fakeUploader{}).Sync(); err != nil {
		t.Fatal(err)
	}
	// "Pull History": the strap's stored samples land with their original
	// time, an hour before anything the incremental read would look at.
	backfilled := start.Add(61 * time.Second).UnixMilli()
	if _, err := db.Exec(`INSERT INTO hr_samples VALUES (?, 71, NULL, NULL, 'ble')`, backfilled); err != nil {
		t.Fatal(err)
	}
	client := &fakeUploader{}
	summary, err := runner(path, statePath, client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.BucketsReread != 1 {
		t.Fatalf("buckets reread = %d, want the one bucket whose count changed", summary.BucketsReread)
	}
	got := sampleTimes(client.all())
	if got[0] != start.UnixMilli() || got[1] != backfilled {
		t.Fatalf("sent %v; want the changed bucket (from %d) re-sent first, including %d", got[:2], start.UnixMilli(), backfilled)
	}
	// Sent once: the next run has nothing in the past to re-read.
	summary, err = runner(path, statePath, &fakeUploader{}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.BucketsReread != 0 {
		t.Fatalf("buckets reread on the run after = %d, want 0", summary.BucketsReread)
	}
}

func TestAWipedDatabaseForgetsItsBucketsAndSendsWhatIsNew(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	addSamples(t, db, now.Add(-3*time.Hour), 10, 10*time.Minute)
	statePath := filepath.Join(t.TempDir(), "state.json")
	if _, err := runner(path, statePath, &fakeUploader{}).Sync(); err != nil {
		t.Fatal(err)
	}
	// Room's destructive migration drops the tables and starts again.
	if _, err := db.Exec(`DELETE FROM hr_samples`); err != nil {
		t.Fatal(err)
	}
	addSamples(t, db, now.Add(-time.Minute), 2, time.Second)
	client := &fakeUploader{}
	summary, err := runner(path, statePath, client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.SamplesSent != 2 || summary.BucketsReread != 0 {
		t.Fatalf("summary = %+v; want the two new samples and nothing to re-read", summary)
	}
	st, _ := loadState(statePath)
	for key := range st.Buckets {
		var bucket int64
		fmt.Sscan(key, &bucket)
		if bucket < now.Add(-30*time.Minute).UnixMilli()/bucketMS {
			t.Fatalf("state still counts emptied bucket %s", key)
		}
	}
}

func TestAnInterruptedRunResumesFromTheLastBatchSent(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	start := now.Add(-5 * time.Hour).Truncate(10 * time.Minute)
	addSamples(t, db, start, 250, time.Minute)
	statePath := filepath.Join(t.TempDir(), "state.json")
	r := runner(path, statePath, &fakeUploader{failAfter: 2})
	r.BatchSize = 100
	if _, err := r.Sync(); err == nil {
		t.Fatal("want the third batch's upload error")
	}
	st, _ := loadState(statePath)
	if want := start.Add(199 * time.Minute).UnixMilli(); st.SamplesCursorMS != want {
		t.Fatalf("cursor after two batches = %d, want %d", st.SamplesCursorMS, want)
	}
	client := &fakeUploader{}
	r = runner(path, statePath, client)
	r.BatchSize = 100
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	got := sampleTimes(client.all())
	if got[len(got)-1] != start.Add(249*time.Minute).UnixMilli() || len(got) > 80 {
		t.Fatalf("resumed run sent %d samples ending %d; want the rest plus the overlap", len(got), got[len(got)-1])
	}
}

func TestRRIntervals(t *testing.T) {
	t.Parallel()
	cases := []struct {
		csv, single any
		want        []float64
	}{
		{"805.00,812.50, 799.25", 799.25, []float64{805, 812.5, 799.25}},
		{"", 812.5, []float64{812.5}},
		{nil, 812.5, []float64{812.5}},
		{"x,,", 790.0, []float64{790}},
		{"x,801,", nil, []float64{801}},
		{nil, nil, []float64{}},
	}
	for _, c := range cases {
		if got := RRIntervals(c.csv, c.single); !reflect.DeepEqual(got, c.want) {
			t.Errorf("RRIntervals(%v, %v) = %v, want %v", c.csv, c.single, got, c.want)
		}
	}
}

func TestSampleRecordCarriesRRListAndUnknownColumnsInRawJSON(t *testing.T) {
	t.Parallel()
	schema := strings.Replace(roomSchema, "source TEXT NOT NULL, PRIMARY KEY(timestampMs)",
		"source TEXT NOT NULL, skinContact INTEGER, PRIMARY KEY(timestampMs)", 1)
	path, db := openWhoopDB(t, schema)
	at := now.Add(-time.Minute).UnixMilli()
	if _, err := db.Exec(`INSERT INTO hr_samples VALUES (?, 64, 790.0, '801.5,790', 'ble', 1)`, at); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`ALTER TABLE daily_cycles ADD COLUMN calibrationVersion TEXT`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO daily_cycles (cycleId, startMs, dayLabel, strain, source, calibrationVersion)
		VALUES ('2026-11-29', ?, 'Sun', 7.5, 'local', 'v3')`, now.Add(-20*time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	client := &fakeUploader{}
	if _, err := runner(path, filepath.Join(t.TempDir(), "s.json"), client).Sync(); err != nil {
		t.Fatal(err)
	}
	samples := client.ofType(RecordHRSample)
	if len(samples) != 1 {
		t.Fatalf("samples = %v", samples)
	}
	envelope := samples[0]
	if envelope["account"] != "zach@example.test" || envelope["device"] != "test-phone" || envelope["source"] != "openwhoop" {
		t.Fatalf("envelope = %v", envelope)
	}
	record := envelope["record"].(map[string]any)
	if !reflect.DeepEqual(record["rr_intervals_ms"], []any{801.5, 790.0}) {
		t.Fatalf("rr_intervals_ms = %v", record["rr_intervals_ms"])
	}
	if !reflect.DeepEqual(record["raw_json"], map[string]any{"skinContact": 1.0}) {
		t.Fatalf("raw_json = %v, want the column the warehouse does not type", record["raw_json"])
	}
	if _, ok := record["rrIntervalsCsv"]; ok {
		t.Fatal("rrIntervalsCsv is read into rr_intervals_ms, not sent again")
	}
	if record["bpm"] != 64.0 || record["source"] != "ble" {
		t.Fatalf("record = %v", record)
	}
	cycle := client.ofType(RecordDailyCycle)[0]["record"].(map[string]any)
	if !reflect.DeepEqual(cycle["raw_json"], map[string]any{"calibrationVersion": "v3"}) || cycle["cycleId"] != "2026-11-29" {
		t.Fatalf("cycle = %v", cycle)
	}
	if cycle["endMs"] != nil || cycle["recoveryScore"] != nil {
		t.Fatalf("a null column must arrive as null: %v", cycle)
	}
}

func TestTablesTheAppHasNotCreatedAreSkipped(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, `CREATE TABLE hr_samples (timestampMs INTEGER NOT NULL, bpm INTEGER NOT NULL,
		rrMs REAL, rrIntervalsCsv TEXT, source TEXT NOT NULL, PRIMARY KEY(timestampMs));`)
	addSamples(t, db, now.Add(-time.Minute), 2, time.Second)
	client := &fakeUploader{}
	summary, err := runner(path, filepath.Join(t.TempDir(), "s.json"), client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"daily_cycles", "activities", "strap_events", "raw_ble_frames"}
	if !reflect.DeepEqual(summary.SkippedTables, want) || summary.SamplesSent != 2 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestAnEmptyDatabaseWithoutTablesSendsNothing(t *testing.T) {
	t.Parallel()
	path, _ := openWhoopDB(t, `CREATE TABLE room_master_table (id INTEGER PRIMARY KEY, identity_hash TEXT);`)
	client := &fakeUploader{}
	summary, err := runner(path, filepath.Join(t.TempDir(), "s.json"), client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if len(summary.SkippedTables) != 5 || len(client.batches) != 0 {
		t.Fatalf("summary = %+v", summary)
	}
}

func TestChangedCyclesAndActivitiesAreSentAgain(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	for _, stmt := range []string{
		`INSERT INTO daily_cycles (cycleId, startMs, endMs, dayLabel, strain, recoveryScore, source)
			VALUES ('c1', 1764370800000, 1764457200000, 'Sat', 10.5, 61, 'local'),
			       ('c2', 1764457200000, NULL, 'Sun', 4.2, NULL, 'local')`,
		`INSERT INTO activities VALUES ('auto-1', 1764440000000, 1764442000000, 'Activity', 8.1, 131, 162,
			900.5, 1, 2, 10, 12, 4, 1, 1, 'local')`,
	} {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	statePath := filepath.Join(t.TempDir(), "s.json")
	first := &fakeUploader{}
	summary, err := runner(path, statePath, first).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.CyclesSent != 2 || summary.ActivitiesSent != 1 {
		t.Fatalf("first run = %+v", summary)
	}
	// Unchanged: nothing to send.
	summary, err = runner(path, statePath, &fakeUploader{}).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.CyclesSent != 0 || summary.ActivitiesSent != 0 || summary.CyclesRead != 2 {
		t.Fatalf("unchanged run = %+v", summary)
	}
	// Today's cycle is recomputed and the activity relabelled.
	if _, err := db.Exec(`UPDATE daily_cycles SET strain = 6.0 WHERE cycleId = 'c2'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`UPDATE activities SET sportName = 'Running', isAutoDetected = 0 WHERE id = 'auto-1'`); err != nil {
		t.Fatal(err)
	}
	client := &fakeUploader{}
	summary, err = runner(path, statePath, client).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.CyclesSent != 1 || summary.ActivitiesSent != 1 {
		t.Fatalf("changed run = %+v", summary)
	}
	cycle := client.ofType(RecordDailyCycle)[0]["record"].(map[string]any)
	activity := client.ofType(RecordActivity)[0]["record"].(map[string]any)
	if cycle["cycleId"] != "c2" || cycle["strain"] != 6.0 {
		t.Fatalf("cycle = %v", cycle)
	}
	if activity["sportName"] != "Running" || activity["isAutoDetected"] != 0.0 {
		t.Fatalf("activity = %v", activity)
	}
}

func TestDryRunRecordsNothingAndCountsClosedHours(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	hour := now.Truncate(time.Hour)
	addSamples(t, db, hour.Add(-2*time.Hour), 3600, time.Second) // a full hour
	addSamples(t, db, hour.Add(-time.Hour), 10, time.Second)
	addSamples(t, db, hour, 5, time.Second) // the open hour is not counted
	statePath := filepath.Join(t.TempDir(), "s.json")
	r := runner(path, statePath, &fakeUploader{})
	r.DryRun = true
	r.ReconcileHours = 3
	summary, err := r.Sync()
	if err != nil {
		t.Fatal(err)
	}
	want := []HourCount{{Hour: hour.Add(-2 * time.Hour), Count: 3600}, {Hour: hour.Add(-time.Hour), Count: 10}}
	if !reflect.DeepEqual(summary.ClosedHourCount, want) || summary.TotalSamples != 3615 {
		t.Fatalf("hour counts = %v total %d, want %v", summary.ClosedHourCount, summary.TotalSamples, want)
	}
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a dry run wrote the state file")
	}
	var out bytes.Buffer
	writeReconciliation(&out, summary)
	if !strings.Contains(out.String(), "hr_samples_hour "+hour.Add(-2*time.Hour).Format("2006-01-02T15:04:05Z")+" 3600\n") {
		t.Fatalf("reconciliation = %q", out.String())
	}
}

func TestObservesTheNewestSampleBeforeSending(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	addSamples(t, db, now.Add(-time.Minute), 3, time.Second)
	var observed []ingestclient.SourceObservation
	r := runner(path, filepath.Join(t.TempDir(), "s.json"), &fakeUploader{})
	r.Observe = func(o ingestclient.SourceObservation) (map[string]any, error) {
		observed = append(observed, o)
		return nil, nil
	}
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	newest := now.Add(-time.Minute + 2*time.Second)
	if len(observed) != 1 || observed[0].Pipeline != "openwhoop" || observed[0].Scope != "zach@example.test/test-phone" ||
		observed[0].NewestAt != common.ISOFormat(newest) || observed[0].NewestID != fmt.Sprint(newest.UnixMilli()) {
		t.Fatalf("observed = %+v", observed)
	}
}

func TestPreflightGuardDefersTheRun(t *testing.T) {
	t.Parallel()
	path, db := openWhoopDB(t, roomSchema)
	addSamples(t, db, now.Add(-time.Minute), 3, time.Second)
	statePath := filepath.Join(t.TempDir(), "s.json")
	client := &fakeUploader{}
	r := runner(path, statePath, client)
	r.BeforeUploadCheck = func() string { return "the app is unreachable" }
	summary, err := r.Sync()
	if err != nil || !summary.Deferred || len(client.batches) != 0 {
		t.Fatalf("summary = %+v err = %v", summary, err)
	}
	if _, err := os.Stat(statePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a deferred run wrote the state file")
	}
}
