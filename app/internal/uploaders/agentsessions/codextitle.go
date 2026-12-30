package agentsessions

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

// Codex keeps the name a thread shows under (in T3 Code and the Codex app)
// in CODEX_HOME/session_index.jsonl, beside the sessions directory, one line
// per rename: {"id": <session id>, "thread_name": ..., "updated_at": ...}.
// No rollout line carries it, so until 2026-12-15 every Codex session reached
// the warehouse untitled.
//
// The name is shipped two ways. Every transcript line carries it as
// record.session.title, so a line shipped after the session is named lands
// titled. And whenever a session's name differs from the last one this
// uploader shipped (file_state's sibling table session_title_state), a
// CodexSessionTitleRecordType record carries the new name on its own: a
// rename touches only the index, never the rollout, and the warehouse
// applies that record to every stored row of the session. Sessions uploaded
// before titles were read have no shipped title, so the first pass after the
// upgrade names all of them.

// CodexSessionTitleRecordType is the record that renames a stored session.
const CodexSessionTitleRecordType = CodexTool + "_session_title"

// codexSessionIndexName is the index Codex keeps in CODEX_HOME.
const codexSessionIndexName = "session_index.jsonl"

// codexSessionIndexPath is CODEX_HOME/session_index.jsonl for a sessions
// directory at CODEX_HOME/sessions.
func codexSessionIndexPath(sessionsRoot string) string {
	return filepath.Join(filepath.Dir(filepath.Clean(sessionsRoot)), codexSessionIndexName)
}

// codexThreadNames reads the session index into session id -> thread name.
// The line with the newest updated_at wins; on a tie (or an unparseable
// time) the later line does, since Codex appends. A newest name that is
// blank names nothing. A missing or unreadable index names nothing.
func codexThreadNames(indexPath string) map[string]string {
	handle, err := os.Open(indexPath)
	if err != nil {
		return nil
	}
	defer handle.Close()
	type entry struct {
		name    string
		updated time.Time
	}
	newest := map[string]entry{}
	reader := bufio.NewReaderSize(handle, 64*1024)
	for {
		raw, err := reader.ReadBytes('\n')
		if len(raw) > 0 {
			var line struct {
				ID         string `json:"id"`
				ThreadName string `json:"thread_name"`
				UpdatedAt  string `json:"updated_at"`
			}
			if json.Unmarshal(raw, &line) == nil && strings.TrimSpace(line.ID) != "" {
				id := strings.ToLower(strings.TrimSpace(line.ID))
				updated, _ := time.Parse(time.RFC3339Nano, strings.TrimSpace(line.UpdatedAt))
				if prior, seen := newest[id]; !seen || !updated.Before(prior.updated) {
					newest[id] = entry{name: strings.TrimSpace(line.ThreadName), updated: updated}
				}
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return nil
			}
			break
		}
	}
	names := make(map[string]string, len(newest))
	for id, e := range newest {
		if e.name != "" {
			names[id] = e.name
		}
	}
	return names
}

// sessionTitle is the title a session file names, or "".
func sessionTitle(file SessionFile) string {
	title, _ := file.Session["title"].(string)
	return title
}

// titleKey is a session's key in the shipped-title map.
func titleKey(tool, sessionID string) string { return tool + "\x00" + sessionID }

type queuedTitle struct {
	tool, sessionID, title string
}

// queueTitle adds a CodexSessionTitleRecordType record for file when its
// name is not the one last shipped; it is recorded as shipped only once the
// batch carrying it is uploaded.
func (r *Runner) queueTitle(file SessionFile, batch *pendingBatch, summary *Summary) error {
	if file.Tool != CodexTool {
		return nil
	}
	title := sessionTitle(file)
	key := titleKey(file.Tool, file.SessionID)
	if title == "" || r.titles[key] == title || batch.titleQueued(key) {
		return nil
	}
	batch.addTitle(map[string]any{
		"schema_version": int64(1),
		"source":         "agent_sessions",
		"account":        r.Account,
		"device":         file.device(r.Device),
		"exported_at":    common.ISOFormat(r.Now()),
		"record_type":    CodexSessionTitleRecordType,
		"record": map[string]any{
			"tool":       file.Tool,
			"session_id": file.SessionID,
			"title":      title,
		},
	}, queuedTitle{tool: file.Tool, sessionID: file.SessionID, title: title})
	summary.TitlesShipped++
	if batch.full() {
		return r.flush(batch)
	}
	return nil
}

// commitTitle records a title as shipped.
func (r *Runner) commitTitle(title queuedTitle) error {
	if r.State != nil {
		if err := r.State.RecordTitle(title.tool, title.sessionID, title.title, r.Now()); err != nil {
			return err
		}
	}
	r.titles[titleKey(title.tool, title.sessionID)] = title.title
	return nil
}
