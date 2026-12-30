package agentsessions

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Contract C11: each pass posts what the device's own transcripts say is
// each tool's newest event, read from the files themselves rather than from
// the lines the tail happened to ship, so a tail that stopped advancing cannot
// hide the lines it never read. marts_ops.source_upstream_health compares it
// with what landed in base_<tool>.events for the same session.
const (
	// observeInterval paces observations: the resident watcher polls every two
	// seconds while active (backing off when idle), and the evidence only needs
	// the collector's cadence.
	observeInterval = 5 * time.Minute
	// observeTailBytes is how much of each transcript's end is read.
	observeTailBytes = 256 << 10
	// observeRecentSpan: every transcript modified within this span of the
	// tool's most recently modified one is read, because the newest-modified
	// file does not always hold the newest event (two Codex rollouts written
	// in the same minute, measured 2026-11-11).
	observeRecentSpan = 24 * time.Hour
)

type newestEvent struct {
	At        time.Time
	SessionID string
}

// eventTime mirrors agent_sessions_drive_ingest's occurred_at for each tool:
// `timestamp` for Claude Code, Codex, OpenClaw and Pi; `created_at` (ISO, or
// epoch seconds or milliseconds) for Muse and Argon; `recorded_at` (epoch
// microseconds, a frame taking its first child's) for Muse Code.
func eventTime(tool string, line map[string]any) (time.Time, bool) {
	switch tool {
	case MuseTool, ArgonTool:
		return museTime(line["created_at"])
	case MuseCodeTool:
		value := line["recorded_at"]
		if _, framed := line["retained_frame"]; framed {
			value = nil
			if children, ok := line["children"].([]any); ok && len(children) > 0 {
				if first, ok := children[0].(map[string]any); ok {
					var child map[string]any
					if json.Unmarshal([]byte(stringOf(first["record_json"])), &child) == nil {
						value = child["recorded_at"]
					}
				}
			}
		}
		micros, ok := numberOf(value)
		if !ok || micros <= 0 {
			return time.Time{}, false
		}
		return time.UnixMicro(int64(micros)).UTC(), true
	default:
		return parseISO(stringOf(line["timestamp"]))
	}
}

func museTime(value any) (time.Time, bool) {
	seconds, ok := numberOf(value)
	if !ok {
		return parseISO(stringOf(value))
	}
	if seconds > 1e11 { // milliseconds
		seconds /= 1000
	}
	if seconds <= 0 {
		return time.Time{}, false
	}
	return time.UnixMicro(int64(seconds * 1e6)).UTC(), true
}

func numberOf(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, true
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
		return f, err == nil
	}
	return 0, false
}

func stringOf(value any) string {
	text, _ := value.(string)
	return text
}

func parseISO(text string) (time.Time, bool) {
	text = strings.TrimSpace(text)
	if text == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05.999999999", "2006-01-02 15:04:05.999999999Z07:00"} {
		if parsed, err := time.Parse(layout, text); err == nil {
			return parsed.UTC(), true
		}
	}
	return time.Time{}, false
}

// newestDeviceEvents reads the end of every recently modified transcript and
// returns each tool's newest event and its session, noting in missed what it
// could not read.
func newestDeviceEvents(files []SessionFile, missed unread) map[string]newestEvent {
	latestMod := map[string]time.Time{}
	mods := make([]time.Time, len(files))
	for i, file := range files {
		if file.Device != "" {
			continue
		}
		mods[i] = time.Unix(0, file.sig.modTime)
		if mods[i].After(latestMod[file.Tool]) {
			latestMod[file.Tool] = mods[i]
		}
	}
	newest := map[string]newestEvent{}
	for i, file := range files {
		if file.Device != "" {
			continue
		}
		if latestMod[file.Tool].Sub(mods[i]) > observeRecentSpan {
			continue
		}
		lines, err := tailLines(file)
		missed.note(file.Tool, err)
		for _, line := range lines {
			at, ok := eventTime(file.Tool, line)
			if ok && at.After(newest[file.Tool].At) {
				newest[file.Tool] = newestEvent{At: at, SessionID: file.SessionID}
			}
		}
	}
	return newest
}

// tailLines parses the complete JSON lines in the last observeTailBytes of a
// transcript (of its decompressed bytes, for a compressed one).
func tailLines(file SessionFile) ([]map[string]any, error) {
	data, start, err := tailBytes(file)
	if err != nil && file.runExportRoot != "" {
		return nil, argonRunExportUnread("1 Argon run export(s)", err)
	}
	if err != nil {
		return nil, fmt.Errorf("%s: %w", file.Path, err)
	}
	if start > 0 {
		// The first line may be cut mid-way; drop it.
		if cut := bytes.IndexByte(data, '\n'); cut >= 0 {
			data = data[cut+1:]
		}
	}
	var lines []map[string]any
	for _, raw := range completeLines(data) {
		var parsed map[string]any
		if json.Unmarshal(bytes.TrimSpace(raw), &parsed) == nil && parsed != nil {
			lines = append(lines, parsed)
		}
	}
	return lines, nil
}

// tailBytes is the last observeTailBytes of file and where they start.
func tailBytes(file SessionFile) ([]byte, int64, error) {
	if file.compressed {
		data, err := readZstdFile(file.Path)
		if err != nil {
			return nil, 0, err
		}
		start := int64(len(data)) - observeTailBytes
		if start < 0 {
			start = 0
		}
		return data[start:], start, nil
	}
	handle, err := openSessionFile(file)
	if err != nil {
		return nil, 0, err
	}
	defer handle.Close()
	info, err := handle.Stat()
	if err != nil {
		return nil, 0, err
	}
	start := info.Size() - observeTailBytes
	if start < 0 {
		start = 0
	}
	if _, err := handle.Seek(start, io.SeekStart); err != nil {
		return nil, 0, err
	}
	data, err := io.ReadAll(io.LimitReader(handle, observeTailBytes))
	return data, start, err
}

// observeNewest posts each tool's newest event, at most once per
// observeInterval, before this pass uploads anything. Never fails the pass.
func (r *Runner) observeNewest(files []SessionFile, missed unread) {
	if r.Observe == nil {
		return
	}
	now := r.Now()
	if !r.lastObserved.IsZero() && now.Sub(r.lastObserved) < observeInterval {
		return
	}
	r.lastObserved = now
	newest := newestDeviceEvents(files, missed)
	store, err := r.openClawStoreNewest()
	missed.note(OpenClawTool, err)
	if store.At.After(newest[OpenClawTool].At) {
		newest[OpenClawTool] = store
	}
	for tool := range missed {
		if _, ok := newest[tool]; !ok {
			newest[tool] = newestEvent{} // observed even when nothing could be read
		}
	}
	exports := strings.TrimSpace(r.Dirs.ArgonRunExports)
	if _, ok := newest[ArgonTool]; !ok && exports != "" && !argonRunExportRootMissing(exports) {
		// A refusal is lifted by a look that reads everything, also when the
		// runner has removed every export by then. A host with no root says
		// nothing: it has no Argon to report on.
		newest[ArgonTool] = newestEvent{}
	}
	for tool, event := range newest {
		readError := ""
		if err := missed[tool]; err != nil {
			readError = err.Error()
			r.Logger.Warningf("Some %s transcripts could not be read: %v", tool, err)
		}
		ingestclient.ObservePartial(r.Observe, r.Logger, tool, r.Account+"/"+r.Device, event.At, event.SessionID,
			"the device's own transcripts: the newest event time", readError, now)
	}
}

// openClawStoreNewest reads the newest events in the OpenClaw SQLite store;
// zero when there is none.
func (r *Runner) openClawStoreNewest() (newestEvent, error) {
	path := r.Dirs.OpenClawStore
	if strings.TrimSpace(path) == "" {
		return newestEvent{}, nil
	}
	if _, err := os.Stat(path); err != nil {
		return newestEvent{}, err
	}
	db, err := common.OpenSQLiteReadOnly(path)
	if err != nil {
		return newestEvent{}, err
	}
	defer db.Close()
	rows, err := common.Query(db, `SELECT session_id, event_json FROM transcript_events ORDER BY rowid DESC LIMIT 200`)
	if err != nil {
		return newestEvent{}, err
	}
	var best newestEvent
	for _, row := range rows {
		var parsed map[string]any
		if json.Unmarshal([]byte(row.String("event_json")), &parsed) != nil {
			continue
		}
		if at, ok := eventTime(OpenClawTool, parsed); ok && at.After(best.At) {
			best = newestEvent{At: at, SessionID: row.String("session_id")}
		}
	}
	return best, nil
}
