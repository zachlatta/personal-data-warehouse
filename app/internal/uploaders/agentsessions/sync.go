package agentsessions

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// DefaultBatchSize is the maximum lines per uploaded batch.
const DefaultBatchSize = 20000

// ErrUploadBlocked is returned when the network/preflight guard refuses the
// run; the CLI reports it as a deliberate skip, not a failure.
type ErrUploadBlocked struct{ Reason string }

func (e *ErrUploadBlocked) Error() string { return e.Reason }

// Summary is the run's counts.
type Summary struct {
	FilesSeen         int
	FilesWithNewLines int
	LinesSelected     int
	LinesSkipped      int
	BatchesUploaded   int
	LimitReached      bool
	// FilesUnchanged counts transcripts (and the OpenClaw store) a
	// SkipUnchanged pass passed over because nothing about them moved.
	FilesUnchanged int
	// TitlesShipped counts session-title records shipped because a
	// session's name differs from the one last shipped (codextitle.go).
	TitlesShipped int
	// LatestModTime is the newest non-future real modification time seen
	// across all discovered transcripts this pass. Zero when no files exist
	// or all mtimes are in the future.
	LatestModTime time.Time
}

// BatchUploader posts one gzipped batch; the ingest client satisfies it.
type BatchUploader func(gzipBytes []byte, exportedAt time.Time) (ingestclient.StoredObject, error)

// Runner ships new transcript lines as gzipped JSONL batches.
type Runner struct {
	Account           string
	Device            string
	Dirs              Dirs
	Upload            BatchUploader
	Logger            common.Logger
	State             *State // nil disables incremental state
	Now               func() time.Time
	Mode              string // "incremental" | "full"
	Limit             int    // 0 = unlimited
	BatchSize         int
	BeforeUploadCheck func() string
	// SkipUnchanged is the resident watcher's mode (`--watch`): a transcript
	// whose size and mtime are what they were when a previous pass left it
	// fully shipped is passed over without a state lookup or a read, and idle
	// passes log nothing.
	SkipUnchanged bool
	// MtimeSettleWindow guards the OpenClaw store against a write in the same
	// mtime tick as the read: a source modified more recently than
	// Now()-MtimeSettleWindow is not marked unchanged until its mtime settles.
	MtimeSettleWindow time.Duration
	// Observe posts each tool's newest event (contract C11); nil disables it.
	Observe ingestclient.ObservationPoster

	checkedNetwork bool
	lastObserved   time.Time
	// shipped is each source's signature as of the last pass that left it
	// fully uploaded; pass holds this pass's candidates until it succeeds.
	shipped map[string]fileSignature
	pass    map[string]fileSignature
	// progress caches file_state in memory after a single bulk LoadAll so a
	// restarted watcher does not issue thousands of per-file SQLite SELECTs.
	progress  map[string]FileProgress
	argonMeta argonMetaCache
	// checkedArgonRunExports: the export root's problem, if any, is logged
	// once per process, so a refused root is not a silently empty source.
	checkedArgonRunExports bool
	// titles is each session's title as last shipped, keyed by titleKey;
	// loaded once from state, then kept current by commitTitle.
	titles map[string]string
}

// fileSignature is what a watcher compares between passes. An append moves
// the size; a SQLite write moves the database's or its WAL's mtime.
// latestModTime is always a real UnixNano timestamp (the max across all paths
// in signatureOf) so settle checks never inspect a hashed/overflowed modTime.
type fileSignature struct {
	size          int64
	modTime       int64
	latestModTime int64
}

func signatureFromInfo(info fs.FileInfo) fileSignature {
	mt := info.ModTime().UnixNano()
	return fileSignature{
		size:          info.Size(),
		modTime:       mt,
		latestModTime: mt,
	}
}

// signatureOf combines a database and its sidecars into one signature.
func signatureOf(paths ...string) (fileSignature, bool) {
	var sig fileSignature
	found := false
	for i, path := range paths {
		info, err := os.Stat(path)
		if err != nil {
			if i == 0 {
				return fileSignature{}, false
			}
			continue
		}
		s := signatureFromInfo(info)
		if !found || s.latestModTime > sig.latestModTime {
			sig.latestModTime = s.latestModTime
		}
		found = true
		sig.size = sig.size*31 + s.size
		sig.modTime = sig.modTime*31 + s.modTime
	}
	return sig, found
}

// futureMtimeTolerance allows minor clock skew when computing LatestModTime
// for idle-backoff decisions while ignoring bogus far-future mtimes.
const futureMtimeTolerance = 5 * time.Second

func (r *Runner) recordLatestModTime(summary *Summary, sig fileSignature) {
	if sig.latestModTime <= 0 {
		return
	}
	mt := time.Unix(0, sig.latestModTime).UTC()
	if mt.After(r.Now().Add(futureMtimeTolerance)) {
		return
	}
	if mt.After(summary.LatestModTime) {
		summary.LatestModTime = mt
	}
}

// unchanged reports whether key still has the signature it was shipped at.
func (r *Runner) unchanged(key string, sig fileSignature) bool {
	if !r.SkipUnchanged {
		return false
	}
	shipped, ok := r.shipped[key]
	return ok && shipped == sig
}

func (r *Runner) isSettled(sig fileSignature) bool {
	if r.MtimeSettleWindow <= 0 {
		return true
	}
	mod := time.Unix(0, sig.latestModTime)
	return r.Now().Sub(mod) >= r.MtimeSettleWindow
}

// caughtUp records that key was read to its end this pass; it becomes
// skippable once the pass's uploads succeed and its mtime has settled.
func (r *Runner) caughtUp(key string, sig fileSignature) {
	if r.SkipUnchanged && r.isSettled(sig) {
		r.pass[key] = sig
	}
}

type pendingBatch struct {
	batchSize int
	records   []map[string]any
	pending   map[string][2]int64 // path -> (offset, line_no) of its last buffered line
	order     []string
	batches   int
	// titles are the session titles whose records are in records, committed
	// as shipped once the batch is uploaded.
	titles []queuedTitle
}

func newPendingBatch(size int) *pendingBatch {
	return &pendingBatch{batchSize: size, pending: map[string][2]int64{}}
}

func (b *pendingBatch) add(record map[string]any, path string, offset, lineNo int64) {
	b.records = append(b.records, record)
	if _, seen := b.pending[path]; !seen {
		b.order = append(b.order, path)
	}
	b.pending[path] = [2]int64{offset, lineNo}
}

func (b *pendingBatch) addTitle(record map[string]any, title queuedTitle) {
	b.records = append(b.records, record)
	b.titles = append(b.titles, title)
}

func (b *pendingBatch) titleQueued(key string) bool {
	for _, title := range b.titles {
		if titleKey(title.tool, title.sessionID) == key {
			return true
		}
	}
	return false
}

func (b *pendingBatch) full() bool { return len(b.records) >= b.batchSize }

func (b *pendingBatch) reset() {
	b.records = nil
	b.pending = map[string][2]int64{}
	b.order = nil
	b.titles = nil
	b.batches++
}

// Sync runs one pass.
func (r *Runner) Sync() (Summary, error) {
	if r.Upload == nil {
		return Summary{}, errors.New("batch uploader is required")
	}
	if r.Mode == "" {
		r.Mode = "incremental"
	}
	if r.Mode != "incremental" && r.Mode != "full" {
		return Summary{}, fmt.Errorf("mode must be 'full' or 'incremental'")
	}
	if r.Now == nil {
		r.Now = func() time.Time { return time.Now().UTC() }
	}
	if r.BatchSize < 1 {
		r.BatchSize = DefaultBatchSize
	}
	if r.SkipUnchanged && r.shipped == nil {
		r.shipped = map[string]fileSignature{}
	}
	if r.Mode == "incremental" && r.State != nil && r.progress == nil {
		loaded, err := r.State.LoadAll()
		if err != nil {
			return Summary{}, err
		}
		r.progress = loaded
	}
	if r.titles == nil {
		r.titles = map[string]string{}
		if r.State != nil {
			loaded, err := r.State.LoadTitles()
			if err != nil {
				return Summary{}, err
			}
			r.titles = loaded
		}
	}
	r.pass = map[string]fileSignature{}
	if !r.checkedArgonRunExports && strings.TrimSpace(r.Dirs.ArgonRunExports) != "" {
		r.checkedArgonRunExports = true
		if err := ArgonRunExportRootProblem(r.Dirs.ArgonRunExports); err != nil {
			r.Logger.Warningf("Skipping the Argon run export root: %v", err)
		}
	}
	missed := unread{}
	files := discover(r.Dirs, missed)
	r.observeNewest(files, missed)
	if !r.SkipUnchanged {
		r.Logger.Infof("Discovered %d agent session transcript file(s)", len(files))
	}
	// One buffer spanning all files so many small transcripts (OpenClaw can
	// have thousands of ~5-line sessions) coalesce into full-size batches
	// instead of one tiny upload per file. A file's offset is only committed
	// once the batch carrying its lines is uploaded, so a crash re-ships the
	// un-acknowledged tail (ingest dedupes by primary key).
	batch := newPendingBatch(r.BatchSize)
	remaining := r.Limit
	summary := Summary{FilesSeen: len(files)}
	for _, file := range files {
		if r.Limit > 0 && remaining <= 0 {
			summary.LimitReached = true
			break
		}
		// Before the unchanged check: a rename moves only the index.
		if err := r.queueTitle(file, batch, &summary); err != nil {
			return summary, err
		}
		result, ok, err := r.readFile(file, batch, remaining, &summary)
		if err != nil {
			return summary, err
		}
		if !ok {
			continue
		}
		if result.selected > 0 {
			summary.FilesWithNewLines++
		}
		summary.LinesSelected += result.selected
		summary.LinesSkipped += result.skipped
		if r.Limit > 0 {
			remaining -= result.selected
		}
		if result.deferred {
			summary.LimitReached = true
			break
		}
	}
	if !summary.LimitReached {
		if err := r.readOpenClawStore(batch, &remaining, &summary); err != nil {
			return summary, err
		}
	}
	if err := r.flush(batch); err != nil {
		return summary, err
	}
	summary.BatchesUploaded = batch.batches
	for key, sig := range r.pass {
		r.shipped[key] = sig
	}
	if r.SkipUnchanged && summary.LinesSelected == 0 && summary.LinesSkipped == 0 && summary.TitlesShipped == 0 {
		return summary, nil
	}
	suffix := ""
	if summary.LimitReached {
		suffix = " (run limit reached; remaining lines deferred to next run)"
	}
	r.Logger.Infof("Agent sessions upload summary: files=%d new=%d lines=%d skipped=%d titles=%d batches=%d%s",
		summary.FilesSeen, summary.FilesWithNewLines, summary.LinesSelected, summary.LinesSkipped, summary.TitlesShipped, summary.BatchesUploaded, suffix)
	return summary, nil
}

type fileResult struct {
	selected int
	skipped  int
	deferred bool
}

func (r *Runner) readFile(file SessionFile, batch *pendingBatch, remaining int, summary *Summary) (fileResult, bool, error) {
	sig := file.sig
	key := file.key()
	r.recordLatestModTime(summary, sig)
	if r.unchanged(key, sig) {
		summary.FilesUnchanged++
		return fileResult{}, false, nil
	}
	if file.compressed {
		return r.readCompressedFile(file, key, batch, remaining)
	}
	size := sig.size
	startOffset, startLine := r.startPosition(key, size)
	if size <= startOffset {
		r.caughtUp(key, sig)
		return fileResult{}, true, nil
	}
	if file.Tool == ArgonTool && file.runExportRoot == "" {
		// A run export carries only what discovery read from its name.
		file.Session = r.argonMeta.sessionMeta(file.Path, file.SessionID)
	}
	handle, err := openSessionFile(file)
	if err != nil {
		return fileResult{}, false, nil
	}
	defer handle.Close()
	if file.runExportRoot != "" && startOffset > 0 && !endsLineAt(handle, startOffset) {
		// A checkpoint renames a fresh copy into place. A copy of the same
		// append-only stream still ends a line where the last pass stopped;
		// one that does not is a different stream, so it is replayed from its
		// start and the warehouse keeps one row per session and step.
		r.Logger.Warningf("Argon run export %s changed before the shipped offset %d; replaying it from the start", file.SessionID, startOffset)
		startOffset, startLine = 0, 0
	}
	if _, err := handle.Seek(startOffset, 0); err != nil {
		return fileResult{}, false, nil
	}
	data := make([]byte, size-startOffset)
	n, _ := readFull(handle, data)
	shortRead := int64(n) < size-startOffset
	data = data[:n]
	return r.shipLines(file, key, sig, data, startOffset, startLine, shortRead, batch, remaining)
}

// readCompressedFile reads a zstd-compressed transcript whole and resumes it
// by LINE count, never by byte offset. Codex rewrites a rollout as it
// compresses it (each line gains an "ordinal" field; line order and count
// are kept), so the byte offset shipped from the live file lands mid-line in
// the compressed copy. Resuming there on 2026-11-29 skipped a partial line
// and shipped every later line under a seq a few lines too high in 116
// porygon sessions. Line N of the compressed copy is line N of the live
// file, so the shipped line count carries over exactly.
func (r *Runner) readCompressedFile(file SessionFile, key string, batch *pendingBatch, remaining int) (fileResult, bool, error) {
	data, err := readZstdFile(file.Path)
	if err != nil {
		r.Logger.Warningf("Skipping unreadable compressed transcript %s: %v", file.Path, err)
		return fileResult{}, false, nil
	}
	startLine := r.shippedLines(key)
	startOffset, ok := offsetAfterLines(data, startLine)
	if !ok || startOffset >= int64(len(data)) {
		r.caughtUp(key, file.sig)
		return fileResult{}, true, nil
	}
	return r.shipLines(file, key, file.sig, data[startOffset:], startOffset, startLine, false, batch, remaining)
}

// shippedLines is how many lines of key have been shipped (0 outside
// incremental mode or without state).
func (r *Runner) shippedLines(key string) int64 {
	if r.Mode != "incremental" || r.State == nil {
		return 0
	}
	return r.progress[key].UploadedLines
}

// offsetAfterLines is the byte offset just past the first n complete lines of
// data; false when data has fewer than n complete lines.
func offsetAfterLines(data []byte, n int64) (int64, bool) {
	offset := 0
	for i := int64(0); i < n; i++ {
		next := bytes.IndexByte(data[offset:], '\n')
		if next < 0 {
			return 0, false
		}
		offset += next + 1
	}
	return int64(offset), true
}

// shipLines buffers each complete line of data, which starts at startOffset
// (line startLine) of the transcript kept under key.
func (r *Runner) shipLines(file SessionFile, key string, sig fileSignature, data []byte, startOffset, startLine int64, shortRead bool, batch *pendingBatch, remaining int) (fileResult, bool, error) {

	offset := startOffset
	lineNo := startLine
	result := fileResult{}
	for _, raw := range completeLines(data) {
		if r.Limit > 0 && remaining-result.selected <= 0 {
			result.deferred = true
			break
		}
		offset += int64(len(raw))
		seq := lineNo
		lineNo++
		parsed, blank := parseLine(raw)
		if parsed == nil {
			if !blank {
				r.Logger.Warningf("Skipping unparseable line %d in %s", seq, file.Path)
			}
			result.skipped++
			continue
		}
		batch.add(r.envelope(file, seq, parsed), key, offset, lineNo)
		result.selected++
		if batch.full() {
			if err := r.flush(batch); err != nil {
				return result, true, err
			}
		}
	}
	if !result.deferred && !shortRead {
		// Read to the end (a trailing partial line stays in the size, so
		// finishing it moves the signature and brings the file back).
		r.caughtUp(key, sig)
	}
	if result.selected == 0 && offset != startOffset {
		// Consumed only skipped/blank lines; advance so we do not reprocess
		// them next run. (Files with selected lines commit via flush.)
		if err := r.commit(key, offset, lineNo); err != nil {
			return result, true, err
		}
	}
	return result, true, nil
}

// parseLine is the one rule for which transcript lines become events: a
// complete line, invalid UTF-8 replaced, trimmed, that decodes to a non-null
// JSON object. blank reports an empty line, which is skipped silently. The
// Muse session manifest counts with this same function, so its counts are
// the warehouse's by construction.
func parseLine(raw []byte) (parsed map[string]any, blank bool) {
	text := strings.TrimSpace(string(bytes.ToValidUTF8(raw, []byte("�"))))
	if text == "" {
		return nil, true
	}
	if err := json.Unmarshal([]byte(text), &parsed); err != nil {
		return nil, false
	}
	return parsed, false
}

// endsLineAt reports whether the byte just before offset is a newline.
func endsLineAt(handle *os.File, offset int64) bool {
	var b [1]byte
	n, err := handle.ReadAt(b[:], offset-1)
	return n == 1 && err == nil && b[0] == '\n'
}

func readFull(handle *os.File, data []byte) (int, error) {
	total := 0
	for total < len(data) {
		n, err := handle.Read(data[total:])
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			break
		}
	}
	return total, nil
}

func (r *Runner) flush(batch *pendingBatch) error {
	if len(batch.records) == 0 {
		return nil
	}
	if err := r.runNetworkCheck(); err != nil {
		return err
	}
	stored, err := r.uploadBatch(batch.records)
	if err != nil {
		return err
	}
	// Commit only after the upload succeeds; pending offsets correspond to
	// lines whose records are in this just-uploaded batch.
	for _, path := range batch.order {
		progress := batch.pending[path]
		if err := r.commit(path, progress[0], progress[1]); err != nil {
			return err
		}
	}
	for _, title := range batch.titles {
		if err := r.commitTitle(title); err != nil {
			return err
		}
	}
	r.Logger.Infof("Uploaded agent-sessions batch %s with %d records", stored.StorageKey, len(batch.records))
	batch.reset()
	return nil
}

// startPosition is where to resume a source. For an OpenClaw store session,
// size is 0 and UploadedOffset is 0 so UploadedLines (the seq cursor) is returned.
func (r *Runner) startPosition(path string, size int64) (offset, line int64) {
	if r.Mode != "incremental" || r.State == nil {
		return 0, 0
	}
	progress := r.progress[path]
	if progress.UploadedOffset > size {
		// File was truncated/rotated; re-read from the beginning.
		return 0, 0
	}
	return progress.UploadedOffset, progress.UploadedLines
}

func (r *Runner) commit(path string, offset, lineNo int64) error {
	if r.State == nil {
		return nil
	}
	if err := r.State.RecordProgress(path, offset, lineNo, r.Now()); err != nil {
		return err
	}
	if r.progress != nil {
		r.progress[path] = FileProgress{
			UploadedOffset: offset,
			UploadedLines:  lineNo,
		}
	}
	return nil
}

func (r *Runner) runNetworkCheck() error {
	if r.BeforeUploadCheck == nil || r.checkedNetwork {
		return nil
	}
	r.checkedNetwork = true
	if reason := r.BeforeUploadCheck(); reason != "" {
		return &ErrUploadBlocked{Reason: reason}
	}
	return nil
}

func (r *Runner) uploadBatch(records []map[string]any) (ingestclient.StoredObject, error) {
	encoded, err := common.GzipJSONL(records)
	if err != nil {
		return ingestclient.StoredObject{}, err
	}
	return r.Upload(encoded, r.Now())
}

func (r *Runner) envelope(file SessionFile, seq int64, line map[string]any) map[string]any {
	return map[string]any{
		"schema_version": int64(1),
		"source":         "agent_sessions",
		"account":        r.Account,
		"device":         file.device(r.Device),
		"exported_at":    common.ISOFormat(r.Now()),
		"record_type":    file.Tool + "_event",
		"record":         r.record(file, seq, line),
	}
}

func (r *Runner) record(file SessionFile, seq int64, line map[string]any) map[string]any {
	record := map[string]any{
		"tool":       file.Tool,
		"session_id": file.SessionID,
		"seq":        seq,
		"line":       line,
	}
	if file.Session != nil {
		record["session"] = file.Session
	}
	return record
}

// completeLines returns only newline-terminated lines (each including its
// trailing \n). A trailing partial line (a transcript being written) is left
// for the next run.
func completeLines(data []byte) [][]byte {
	var lines [][]byte
	start := 0
	for {
		idx := bytes.IndexByte(data[start:], '\n')
		if idx < 0 {
			break
		}
		lines = append(lines, data[start:start+idx+1])
		start += idx + 1
	}
	return lines
}
