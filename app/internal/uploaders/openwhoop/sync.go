// Package openwhoop uploads what the OpenWhoop app (com.zachlatta.whoop) on
// the Pixel records from Zach's WHOOP strap over Bluetooth: heart rate about
// once a second with every beat-to-beat (RR) interval the strap sends, and the
// app's own local estimates of each day (strain, recovery, sleep) and of each
// activity. WHOOP's cloud API never exposes RR intervals and keeps heart rate
// at six-second resolution, so this is the only full-resolution copy.
//
// The uploader runs as root on the phone. It opens the app's Room database
// (open_whoop.db, WAL mode) read-only, and only while the app has it open:
// opening it when its -wal/-shm files are absent would have root create them,
// owned by root, and lock the app out of its own database.
//
// Columns are read by name (PRAGMA table_info), so a column the app adds
// later rides along in the record's raw_json instead of breaking the read,
// and a table the app has not created yet is skipped.
//
// hr_samples is read incrementally: a state file keeps the newest timestampMs
// sent, and each run reads again from the start of the ten-minute bucket ten
// minutes before it (the warehouse upserts by sample time, so the overlap only
// re-sends). The app's "Pull History" writes the strap's stored history with
// its original, older timestamps, which no fixed overlap catches, so the state
// also keeps how many samples each ten-minute bucket of the last week held
// when it was sent; a bucket whose count changed is read and sent again. The
// first run (or a lost state file) sends the whole table, in batches, saving
// progress after each one.
//
// daily_cycles and activities are small and change in place (a day's
// estimate is recomputed, an activity relabelled): each run reads them whole
// and sends the rows whose content hash changed.
//
// raw_ble_frames (every strap frame the app does not turn into heart rate,
// ~110k a day, payload as lowercase hex) and strap_events (wrist on/off,
// battery, link up/down) are append-only, from Room schema 4. Each is read
// incrementally by its own time column (receivedAtMs, timestampMs): the state
// keeps the newest time sent, and each run reads again from ten minutes before
// it, which covers the app's batched writes (every 10 s); the warehouse
// upserts by (time, phone row id), so the overlap only re-sends. They are read
// in (time, id) order, so frames sharing a millisecond are never split across
// a page and lost. The phone prunes raw frames after 14 days, so a frame not
// sent by then is gone. The first run (or a lost state file) sends the whole
// table, in batches, saving progress after each; raw_ble_frames goes last so
// its backlog never holds up the small tables.
//
// Every row is keyed by (account, device).
package openwhoop

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// DefaultDatabasePath is the OpenWhoop app's Room database on the phone.
const DefaultDatabasePath = "/data/data/com.zachlatta.whoop/databases/open_whoop.db"

// Pipeline is the warehouse pipeline (and heartbeat) id.
const Pipeline = "openwhoop"

// DefaultBatchSize is records per batch. A sample is ~250 bytes of JSON in
// its envelope, so a batch is ~2.5 MB before gzip.
const DefaultBatchSize = 10000

// sampleOverlap is how far before the newest sample sent each run reads again.
const sampleOverlap = 10 * time.Minute

// bucketMS is the width of the buckets whose sample counts the state keeps.
const bucketMS = int64(10 * time.Minute / time.Millisecond)

// bucketLookback is how far back the counts are kept and checked. The
// strap's own history buffer holds days, not weeks.
const bucketLookback = 7 * 24 * time.Hour

// pageSize is rows per SELECT while streaming hr_samples.
const pageSize = 5000

// Record types in the batch envelope.
const (
	RecordHRSample   = "hr_sample"
	RecordDailyCycle = "daily_cycle"
	RecordActivity   = "activity"
	RecordStrapEvent = "strap_event"
	// RecordRawBLEFrame is one raw strap frame.
	RecordRawBLEFrame = "raw_ble_frame"
)

// table is one Room table the uploader reads.
type table struct {
	name       string
	recordType string
	// key is the primary key column.
	key string
	// known are the columns the warehouse types; any other column goes to
	// the record's raw_json.
	known []string
	// timeColumn, for an append-only table, is the column it is read
	// incrementally by (with key as the tiebreak).
	timeColumn string
}

var (
	hrSamplesTable = table{
		name: "hr_samples", recordType: RecordHRSample, key: "timestampMs",
		known: []string{"timestampMs", "bpm", "rrMs", "rrIntervalsCsv", "source"},
	}
	dailyCyclesTable = table{
		name: "daily_cycles", recordType: RecordDailyCycle, key: "cycleId",
		known: []string{
			"cycleId", "startMs", "endMs", "sleepStartMs", "sleepEndMs", "dayLabel", "strain",
			"recoveryScore", "rhrBpm", "hrvMs", "sleepPerformancePct", "sleepEfficiencyPct",
			"sleepConsistencyPct", "sleepNeedMinutes", "asleepMinutes", "lightMinutes", "swsMinutes",
			"remMinutes", "awakeMinutes", "respiratoryRate", "spo2Pct", "skinTempC", "kilojoules",
			"avgHr", "maxHr", "source",
		},
	}
	activitiesTable = table{
		name: "activities", recordType: RecordActivity, key: "id",
		known: []string{
			"id", "startMs", "endMs", "sportName", "strain", "avgHr", "maxHr", "kilojoules",
			"z0Min", "z1Min", "z2Min", "z3Min", "z4Min", "z5Min", "isAutoDetected", "source",
		},
	}
	strapEventsTable = table{
		name: "strap_events", recordType: RecordStrapEvent, key: "id", timeColumn: "timestampMs",
		known: []string{"id", "timestampMs", "type", "value", "detail"},
	}
	rawFramesTable = table{
		name: "raw_ble_frames", recordType: RecordRawBLEFrame, key: "id", timeColumn: "receivedAtMs",
		known: []string{
			"id", "receivedAtMs", "strapTimeMs", "characteristic", "packetType", "commandOrEvent",
			"parsedAs", "payloadHex",
		},
	}
	// appendOnlyTables are sent in this order, the big one last.
	appendOnlyTables = []table{strapEventsTable, rawFramesTable}
)

// Uploader is what the runner needs from the ingest client.
type Uploader interface {
	UploadOpenWhoopBatch(gzipBytes []byte, exportedAt string) (ingestclient.StoredObject, error)
}

// HourCount is how many hr_samples one closed UTC hour holds on the phone.
type HourCount struct {
	Hour  time.Time
	Count int64
}

// Summary is one run's counts.
type Summary struct {
	SamplesRead     int
	SamplesSent     int
	BucketsReread   int
	CyclesRead      int
	CyclesSent      int
	ActivitiesRead  int
	ActivitiesSent  int
	StrapEventsRead int
	StrapEventsSent int
	FramesRead      int
	FramesSent      int
	Batches         int
	Deferred        bool
	SkippedTables   []string
	NewestSampleAt  time.Time
	TotalSamples    int64
	ClosedHourCount []HourCount
}

// Runner sends one run.
type Runner struct {
	DatabasePath      string
	StatePath         string
	Account           string
	Device            string
	Client            Uploader
	Logger            common.Logger
	Now               func() time.Time
	BatchSize         int
	DryRun            bool
	BeforeUploadCheck func() string
	// Observe posts the phone's own newest sample (contract C11); nil
	// disables it.
	Observe ingestclient.ObservationPoster
	// ReconcileHours, in a dry run, is how many closed UTC hours of
	// hr_samples counts to report for reconciling against the warehouse.
	ReconcileHours int
}

type state struct {
	// SamplesCursorMS is the newest hr_samples timestampMs sent: every
	// sample at or before it is in the warehouse.
	SamplesCursorMS int64 `json:"samples_cursor_ms"`
	// Buckets is the sample count of each ten-minute bucket (by bucket
	// index, timestampMs / bucketMS) when it was last read whole.
	Buckets map[string]int64 `json:"buckets"`
	// Cycles and Activities are a content hash per row sent, by row id.
	Cycles     map[string]string `json:"cycles"`
	Activities map[string]string `json:"activities"`
	// Cursors is, per append-only table, the newest time sent (ms): every
	// row at or before it is in the warehouse.
	Cursors map[string]int64 `json:"cursors"`
}

// sendState is what one run has read and sent so far.
type sendState struct {
	r          *Runner
	st         *state
	summary    *Summary
	pending    []pendingRecord
	guarded    bool
	readCounts map[int64]int64
	lastSentMS int64
	cycles     map[string]string
	activities map[string]string
	// lastSentTime is, per append-only table, the time of the last row sent.
	lastSentTime map[string]int64
	// lookbackBucket is the oldest bucket whose count is kept.
	lookbackBucket int64
}

type pendingRecord struct {
	recordType string
	record     map[string]any
	sampleMS   int64
	id         string
	hash       string
	// table is an append-only record's table.
	table string
}

// Sync reads the OpenWhoop database and sends what is new or changed.
func (r *Runner) Sync() (Summary, error) {
	if r.Client == nil {
		return Summary{}, errors.New("ingest client is required")
	}
	if r.DatabasePath == "" {
		r.DatabasePath = DefaultDatabasePath
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.BatchSize <= 0 {
		r.BatchSize = DefaultBatchSize
	}
	var summary Summary
	if _, err := os.Stat(r.DatabasePath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			r.Logger.Warningf("Skipping OpenWhoop upload: %s does not exist (is the app installed and opened?)", r.DatabasePath)
			summary.Deferred = true
			return summary, nil
		}
		return summary, err
	}
	// Room keeps the database in WAL mode. Opening it read-only while the
	// app has it open is an ordinary second reader; opening it when its
	// -wal/-shm files are absent would have root create them, owned by
	// root, and lock the app out of its own database. So wait for the app.
	for _, suffix := range []string{"-wal", "-shm"} {
		if _, err := os.Stat(r.DatabasePath + suffix); err != nil {
			r.Logger.Warningf("Skipping OpenWhoop upload: %s%s is absent (the app has not opened its database)", r.DatabasePath, suffix)
			summary.Deferred = true
			return summary, nil
		}
	}
	st, err := loadState(r.StatePath)
	if err != nil {
		return summary, err
	}
	db, err := common.OpenSQLiteReadOnly(r.DatabasePath)
	if err != nil {
		return summary, err
	}
	defer db.Close()

	now := r.Now()
	s := &sendState{
		r: r, st: &st, summary: &summary, readCounts: map[int64]int64{},
		cycles: map[string]string{}, activities: map[string]string{}, lastSentTime: map[string]int64{},
		lookbackBucket: now.Add(-bucketLookback).UnixMilli() / bucketMS,
	}
	hrColumns, err := s.send(db, now)
	if reason, ok := IsDeferred(err); ok {
		r.Logger.Warningf("Skipping OpenWhoop upload: %s", reason)
		summary.Deferred = true
		return summary, nil
	}
	if err != nil {
		return summary, err
	}
	if r.DryRun && len(hrColumns) > 0 {
		summary.ClosedHourCount, err = closedHourCounts(db, now, r.ReconcileHours)
		if err != nil {
			return summary, err
		}
	}
	if r.DryRun {
		return summary, nil
	}
	if len(hrColumns) > 0 {
		st.SamplesCursorMS = max(st.SamplesCursorMS, s.lastSentMS)
	}
	// A row that left the phone is forgotten, so it is sent again if it
	// comes back. A table that does not exist yet keeps nothing.
	st.Cycles = s.cycles
	st.Activities = s.activities
	return summary, writeState(r.StatePath, st)
}

// send reads every table and sends what changed; it returns hr_samples'
// columns (none when the table does not exist yet).
func (s *sendState) send(db *sql.DB, now time.Time) ([]string, error) {
	r, summary := s.r, s.summary

	hrColumns, err := tableColumns(db, hrSamplesTable.name)
	if err != nil {
		return nil, err
	}
	if len(hrColumns) == 0 {
		summary.SkippedTables = append(summary.SkippedTables, hrSamplesTable.name)
	} else {
		if !slices.Contains(hrColumns, hrSamplesTable.key) {
			return nil, fmt.Errorf("%s has no %s column", hrSamplesTable.name, hrSamplesTable.key)
		}
		if err := r.observe(db, summary, now); err != nil {
			return nil, err
		}
		if err := s.sendSamples(db, hrColumns); err != nil {
			return nil, err
		}
	}
	for _, t := range []table{dailyCyclesTable, activitiesTable} {
		if err := s.sendChangedRows(db, t); err != nil {
			return nil, err
		}
	}
	for _, t := range appendOnlyTables {
		if err := s.sendAppended(db, t); err != nil {
			return nil, err
		}
	}
	return hrColumns, s.flush()
}

// observe records the database's own newest sample (contract C11) before
// anything is sent, and the total a dry run reports.
func (r *Runner) observe(db *sql.DB, summary *Summary, now time.Time) error {
	var newest sql.NullInt64
	// max() of the primary key is one index seek; count(*) walks the whole
	// table, so only a dry run (a reconciliation) pays for it.
	if err := db.QueryRow(`SELECT max("timestampMs") FROM "hr_samples"`).Scan(&newest); err != nil {
		return fmt.Errorf("hr_samples newest: %w", err)
	}
	if r.DryRun {
		if err := db.QueryRow(`SELECT count(*) FROM "hr_samples"`).Scan(&summary.TotalSamples); err != nil {
			return fmt.Errorf("hr_samples count: %w", err)
		}
	}
	if !newest.Valid || newest.Int64 <= 0 {
		return nil
	}
	summary.NewestSampleAt = time.UnixMilli(newest.Int64).UTC()
	if !r.DryRun {
		ingestclient.Observe(r.Observe, r.Logger, Pipeline, r.Account+"/"+r.Device,
			summary.NewestSampleAt, strconv.FormatInt(newest.Int64, 10),
			"open_whoop.db on the phone: the newest hr_samples timestampMs", now)
	}
	return nil
}

// sendSamples streams hr_samples oldest first: every bucket whose count
// changed since it was sent, then everything from the incremental start.
func (s *sendState) sendSamples(db *sql.DB, columns []string) error {
	st := s.st
	lookbackBucket := s.lookbackBucket
	startMS := int64(0)
	if st.SamplesCursorMS > 0 {
		startMS = ((st.SamplesCursorMS - sampleOverlap.Milliseconds()) / bucketMS) * bucketMS
		startMS = max(startMS, 0)
	}
	var stale []int64
	if startMS > 0 {
		counts, err := bucketCounts(db, lookbackBucket*bucketMS, startMS)
		if err != nil {
			return err
		}
		seen := map[int64]bool{}
		for bucket, count := range counts {
			seen[bucket] = true
			if st.Buckets[strconv.FormatInt(bucket, 10)] != count {
				stale = append(stale, bucket)
			}
		}
		// A bucket the phone no longer holds (the app wiped its database)
		// has nothing to send; forget it.
		for key := range st.Buckets {
			bucket, _ := strconv.ParseInt(key, 10, 64)
			if bucket < startMS/bucketMS && !seen[bucket] {
				delete(st.Buckets, key)
			}
		}
		sort.Slice(stale, func(i, j int) bool { return stale[i] < stale[j] })
	}
	for _, bucket := range stale {
		s.summary.BucketsReread++
		if err := s.streamSamples(db, columns, bucket*bucketMS, (bucket+1)*bucketMS); err != nil {
			return err
		}
	}
	if err := s.streamSamples(db, columns, startMS, math.MaxInt64); err != nil {
		return err
	}
	// Everything from startMS was just read: a bucket there that read
	// nothing holds nothing now.
	for key := range st.Buckets {
		bucket, _ := strconv.ParseInt(key, 10, 64)
		if bucket >= startMS/bucketMS && s.readCounts[bucket] == 0 {
			delete(st.Buckets, key)
		}
	}
	// Keep counts only for the lookback; older buckets are never checked.
	for key := range st.Buckets {
		if bucket, _ := strconv.ParseInt(key, 10, 64); bucket < lookbackBucket {
			delete(st.Buckets, key)
		}
	}
	return nil
}

// streamSamples reads [fromMS, toMS) in pages and queues each sample.
func (s *sendState) streamSamples(db *sql.DB, columns []string, fromMS, toMS int64) error {
	query := fmt.Sprintf(`SELECT %s FROM "hr_samples" WHERE "timestampMs" >= ? AND "timestampMs" < ? ORDER BY "timestampMs" LIMIT ?`,
		quotedList(columns))
	next := fromMS
	for {
		page, err := common.Query(db, query, next, toMS, pageSize)
		if err != nil {
			return fmt.Errorf("hr_samples: %w", err)
		}
		for _, scanned := range page {
			row := jsonSafe(scanned)
			ms := common.ToInt(row["timestampMs"])
			s.readCounts[ms/bucketMS]++
			s.summary.SamplesRead++
			if err := s.queue(pendingRecord{recordType: RecordHRSample, record: SampleRecord(row), sampleMS: ms}); err != nil {
				return err
			}
			next = ms + 1
		}
		if len(page) < pageSize {
			return nil
		}
	}
}

// sendChangedRows reads a mutable table whole and queues the rows whose
// content changed since they were sent.
func (s *sendState) sendChangedRows(db *sql.DB, t table) error {
	columns, err := tableColumns(db, t.name)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		s.summary.SkippedTables = append(s.summary.SkippedTables, t.name)
		return nil
	}
	if !slices.Contains(columns, t.key) {
		return fmt.Errorf("%s has no %s column", t.name, t.key)
	}
	scanned, err := common.Query(db, fmt.Sprintf(`SELECT %s FROM %s ORDER BY %s`, quotedList(columns), quote(t.name), quote(t.key)))
	if err != nil {
		return fmt.Errorf("%s: %w", t.name, err)
	}
	all := make([]map[string]any, 0, len(scanned))
	for _, row := range scanned {
		all = append(all, jsonSafe(row))
	}
	sent := s.st.Cycles
	kept := s.cycles
	if t.recordType == RecordActivity {
		sent = s.st.Activities
		kept = s.activities
	}
	for _, row := range all {
		record := Record(t, row)
		id := fmt.Sprint(row[t.key])
		hash := contentHash(record)
		if t.recordType == RecordActivity {
			s.summary.ActivitiesRead++
		} else {
			s.summary.CyclesRead++
		}
		if sent[id] == hash {
			kept[id] = hash
			continue
		}
		if err := s.queue(pendingRecord{recordType: t.recordType, record: record, id: id, hash: hash}); err != nil {
			return err
		}
	}
	return nil
}

// sendAppended streams an append-only table oldest first, from ten minutes
// before the newest time sent (the whole table on a first run), paging by
// (time, id) so rows sharing a millisecond are all read.
func (s *sendState) sendAppended(db *sql.DB, t table) error {
	columns, err := tableColumns(db, t.name)
	if err != nil {
		return err
	}
	if len(columns) == 0 {
		s.summary.SkippedTables = append(s.summary.SkippedTables, t.name)
		return nil
	}
	for _, required := range []string{t.key, t.timeColumn} {
		if !slices.Contains(columns, required) {
			return fmt.Errorf("%s has no %s column", t.name, required)
		}
	}
	startMS := int64(0)
	if cursor := s.st.Cursors[t.name]; cursor > 0 {
		startMS = max(cursor-sampleOverlap.Milliseconds(), 0)
	}
	// The (time, id) order rides the time index, which carries the rowid.
	query := fmt.Sprintf(`SELECT %s FROM %s WHERE %s >= ? AND (%s > ? OR %s > ?) ORDER BY %s, %s LIMIT ?`,
		quotedList(columns), quote(t.name), quote(t.timeColumn), quote(t.timeColumn), quote(t.key),
		quote(t.timeColumn), quote(t.key))
	lastMS, lastID := startMS, int64(math.MinInt64)
	for {
		page, err := common.Query(db, query, lastMS, lastMS, lastID, pageSize)
		if err != nil {
			return fmt.Errorf("%s: %w", t.name, err)
		}
		for _, scanned := range page {
			row := jsonSafe(scanned)
			lastMS, lastID = common.ToInt(row[t.timeColumn]), common.ToInt(row[t.key])
			if t.recordType == RecordRawBLEFrame {
				s.summary.FramesRead++
			} else {
				s.summary.StrapEventsRead++
			}
			if err := s.queue(pendingRecord{recordType: t.recordType, record: Record(t, row), sampleMS: lastMS, table: t.name}); err != nil {
				return err
			}
		}
		if len(page) < pageSize {
			return nil
		}
	}
}

func (s *sendState) queue(rec pendingRecord) error {
	s.pending = append(s.pending, rec)
	if len(s.pending) >= s.r.BatchSize {
		return s.flush()
	}
	return nil
}

// flush sends the queued records as one batch and saves progress.
func (s *sendState) flush() error {
	if len(s.pending) == 0 {
		return nil
	}
	r := s.r
	if !s.guarded {
		s.guarded = true
		if r.BeforeUploadCheck != nil {
			if reason := r.BeforeUploadCheck(); reason != "" {
				return errDeferred{reason}
			}
		}
	}
	exportedAt := r.Now()
	envelopes := make([]map[string]any, 0, len(s.pending))
	for _, rec := range s.pending {
		envelopes = append(envelopes, Envelope(r.Account, r.Device, exportedAt, rec.recordType, rec.record))
	}
	body, err := common.GzipJSONL(envelopes)
	if err != nil {
		return err
	}
	stored, err := r.Client.UploadOpenWhoopBatch(body, common.ISOFormat(exportedAt))
	if err != nil {
		return err
	}
	s.summary.Batches++
	for _, rec := range s.pending {
		switch rec.recordType {
		case RecordHRSample:
			s.summary.SamplesSent++
			s.lastSentMS = rec.sampleMS
		case RecordDailyCycle:
			s.summary.CyclesSent++
			s.cycles[rec.id] = rec.hash
		case RecordActivity:
			s.summary.ActivitiesSent++
			s.activities[rec.id] = rec.hash
		case RecordStrapEvent:
			s.summary.StrapEventsSent++
			s.lastSentTime[rec.table] = rec.sampleMS
		case RecordRawBLEFrame:
			s.summary.FramesSent++
			s.lastSentTime[rec.table] = rec.sampleMS
		}
	}
	r.Logger.Infof("Uploaded OpenWhoop batch %s with %d records", stored.StorageKey, len(s.pending))
	s.pending = s.pending[:0]
	if r.DryRun {
		return nil
	}
	// Progress: every sample at or before the last one sent is in the
	// warehouse (samples go oldest first), and each bucket read so far holds
	// what was read of it. A bucket still being read is read again from its
	// start next run, because the next run starts at or before it.
	if s.lastSentMS > 0 {
		s.st.SamplesCursorMS = s.lastSentMS
		for bucket, count := range s.readCounts {
			if bucket >= s.lookbackBucket {
				s.st.Buckets[strconv.FormatInt(bucket, 10)] = count
			}
		}
	}
	for id, hash := range s.cycles {
		s.st.Cycles[id] = hash
	}
	for id, hash := range s.activities {
		s.st.Activities[id] = hash
	}
	// Append-only tables go oldest first, so every row at or before the last
	// one sent is in the warehouse.
	for name, ms := range s.lastSentTime {
		s.st.Cursors[name] = ms
	}
	return writeState(r.StatePath, *s.st)
}

type errDeferred struct{ reason string }

func (e errDeferred) Error() string { return "upload deferred: " + e.reason }

// IsDeferred reports whether err is the preflight guard deferring a run.
func IsDeferred(err error) (string, bool) {
	var d errDeferred
	if errors.As(err, &d) {
		return d.reason, true
	}
	return "", false
}

// SampleRecord is one hr_samples row as sent: timestampMs, bpm and source by
// name, the RR intervals as a list of milliseconds, and any column the
// warehouse does not type in raw_json.
func SampleRecord(row map[string]any) map[string]any {
	record := Record(hrSamplesTable, row)
	delete(record, "rrMs")
	delete(record, "rrIntervalsCsv")
	rr := RRIntervals(row["rrIntervalsCsv"], row["rrMs"])
	list := make([]any, len(rr))
	for i, v := range rr {
		list[i] = v
	}
	record["rr_intervals_ms"] = list
	return record
}

// Record is one row as sent: the columns the warehouse types under their own
// names, every other column in raw_json.
func Record(t table, row map[string]any) map[string]any {
	record := map[string]any{}
	raw := map[string]any{}
	for name, value := range row {
		if slices.Contains(t.known, name) {
			record[name] = value
		} else {
			raw[name] = value
		}
	}
	record["raw_json"] = raw
	return record
}

// RRIntervals is the app's own reading of a sample's beat-to-beat intervals:
// the comma-separated list when it has any number, else the single rrMs,
// else none.
func RRIntervals(csv, single any) []float64 {
	out := []float64{}
	if text, ok := csv.(string); ok {
		for _, part := range strings.Split(text, ",") {
			value, err := strconv.ParseFloat(strings.TrimSpace(part), 64)
			if err == nil && !math.IsNaN(value) && !math.IsInf(value, 0) {
				out = append(out, value)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	switch v := single.(type) {
	case float64:
		if !math.IsNaN(v) && !math.IsInf(v, 0) {
			out = append(out, v)
		}
	case int64:
		out = append(out, float64(v))
	}
	return out
}

// Envelope wraps one record for the batch.
func Envelope(account, device string, exportedAt time.Time, recordType string, record map[string]any) map[string]any {
	return map[string]any{
		"schema_version": int64(1),
		"source":         Pipeline,
		"account":        account,
		"device":         device,
		"exported_at":    common.ISOFormat(exportedAt),
		"record_type":    recordType,
		"record":         record,
	}
}

// tableColumns returns a table's column names in order, or none when the
// table does not exist.
func tableColumns(db *sql.DB, name string) ([]string, error) {
	quoted, err := common.QuoteIdentifier(name)
	if err != nil {
		return nil, err
	}
	rows, err := common.Query(db, "PRAGMA table_info("+quoted+")")
	if err != nil {
		return nil, fmt.Errorf("%s columns: %w", name, err)
	}
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		out = append(out, row.String("name"))
	}
	return out, nil
}

// bucketCounts is how many samples each ten-minute bucket in [fromMS, toMS)
// holds now.
func bucketCounts(db *sql.DB, fromMS, toMS int64) (map[int64]int64, error) {
	rows, err := db.Query(`SELECT "timestampMs" / ?, count(*) FROM "hr_samples"
		WHERE "timestampMs" >= ? AND "timestampMs" < ? GROUP BY 1`, bucketMS, fromMS, toMS)
	if err != nil {
		return nil, fmt.Errorf("hr_samples bucket counts: %w", err)
	}
	defer rows.Close()
	out := map[int64]int64{}
	for rows.Next() {
		var bucket, count int64
		if err := rows.Scan(&bucket, &count); err != nil {
			return nil, err
		}
		out[bucket] = count
	}
	return out, rows.Err()
}

// closedHourCounts is the sample count of each of the last n closed UTC hours
// that holds any, oldest first: the numbers to reconcile against
// base_openwhoop.hr_samples.
func closedHourCounts(db *sql.DB, now time.Time, n int) ([]HourCount, error) {
	if n <= 0 {
		return nil, nil
	}
	hourMS := time.Hour.Milliseconds()
	end := now.Truncate(time.Hour).UnixMilli()
	start := end - int64(n)*hourMS
	rows, err := db.Query(`SELECT "timestampMs" / ?, count(*) FROM "hr_samples"
		WHERE "timestampMs" >= ? AND "timestampMs" < ? GROUP BY 1 ORDER BY 1`, hourMS, start, end)
	if err != nil {
		return nil, fmt.Errorf("hr_samples hour counts: %w", err)
	}
	defer rows.Close()
	var out []HourCount
	for rows.Next() {
		var hour, count int64
		if err := rows.Scan(&hour, &count); err != nil {
			return nil, err
		}
		out = append(out, HourCount{Hour: time.UnixMilli(hour * hourMS).UTC(), Count: count})
	}
	return out, rows.Err()
}

// jsonSafe is a scanned row's values as JSON can carry them: text for bytes,
// null for a float JSON cannot carry, 0/1 for a boolean.
func jsonSafe(scanned common.Row) map[string]any {
	row := make(map[string]any, len(scanned.Columns))
	for _, name := range scanned.Columns {
		switch v := scanned.Values[name].(type) {
		case []byte:
			row[name] = string(v)
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				row[name] = nil
			} else {
				row[name] = v
			}
		case bool:
			if v {
				row[name] = int64(1)
			} else {
				row[name] = int64(0)
			}
		default:
			row[name] = v
		}
	}
	return row
}

func quote(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func quotedList(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quote(n)
	}
	return strings.Join(quoted, ", ")
}

func contentHash(record map[string]any) string {
	raw, _ := json.Marshal(record)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:16])
}

func loadState(path string) (state, error) {
	st := state{
		Buckets: map[string]int64{}, Cycles: map[string]string{}, Activities: map[string]string{},
		Cursors: map[string]int64{},
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return st, nil
	}
	if err != nil {
		return st, err
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return st, fmt.Errorf("state file %s: %w", path, err)
	}
	if st.Buckets == nil {
		st.Buckets = map[string]int64{}
	}
	if st.Cycles == nil {
		st.Cycles = map[string]string{}
	}
	if st.Activities == nil {
		st.Activities = map[string]string{}
	}
	if st.Cursors == nil {
		st.Cursors = map[string]int64{}
	}
	return st, nil
}

func writeState(path string, st state) error {
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return common.WriteFileAtomic(path, raw, 0o600)
}
