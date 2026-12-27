package agentsessions

import (
	"os"
	"path/filepath"
	"testing"
)

const codexTitledID = "aaaaaaaa-0000-0000-0000-000000000001"

// codexTitleFixture writes one live rollout and a session_index.jsonl beside
// the sessions directory, as Codex keeps them in CODEX_HOME.
func codexTitleFixture(t *testing.T, index string) (Dirs, string) {
	t.Helper()
	root := t.TempDir()
	sessions := filepath.Join(root, "sessions")
	rollout := filepath.Join(sessions, "2026", "11", "08", codexLive)
	writePlain(t, rollout, []byte(`{"timestamp":"2026-11-08T17:02:00Z","type":"session_meta"}`+"\n"+
		`{"timestamp":"2026-11-08T17:03:00Z","type":"event_msg"}`+"\n"))
	writePlain(t, filepath.Join(root, "session_index.jsonl"), []byte(index))
	return Dirs{CodexSessions: sessions, CodexArchivedSessions: filepath.Join(root, "archived_sessions")}, root
}

func appendIndex(t *testing.T, root, line string) {
	t.Helper()
	handle, err := os.OpenFile(filepath.Join(root, "session_index.jsonl"), os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if _, err := handle.WriteString(line); err != nil {
		t.Fatal(err)
	}
}

// titleRecords are the codex_session_title records shipped, by session.
func titleRecords(uploads *fakeUploads) map[string][]string {
	got := map[string][]string{}
	for _, batch := range uploads.batches {
		for _, record := range batch {
			if record["record_type"] != CodexSessionTitleRecordType {
				continue
			}
			payload := record["record"].(map[string]any)
			got[payload["session_id"].(string)] = append(got[payload["session_id"].(string)], payload["title"].(string))
		}
	}
	return got
}

func eventRecords(uploads *fakeUploads) []map[string]any {
	var got []map[string]any
	for _, batch := range uploads.batches {
		for _, record := range batch {
			if record["record_type"] == CodexTool+"_event" {
				got = append(got, record["record"].(map[string]any))
			}
		}
	}
	return got
}

// Codex keeps the thread name the user sees (T3 Code, the Codex app) only in
// ~/.codex/session_index.jsonl, one line per rename; no rollout line carries
// it, so every Codex session reached the warehouse untitled.
// The newest line for an id is the name.
func TestCodexSessionTitleIsTheNewestThreadNameInTheSessionIndex(t *testing.T) {
	t.Parallel()
	dirs, _ := codexTitleFixture(t,
		`{"id":"`+codexTitledID+`","thread_name":"First name","updated_at":"2026-11-08T17:05:00Z"}`+"\n"+
			`{"id":"`+codexTitledID+`","thread_name":"Renamed thread","updated_at":"2026-11-08T18:00:00Z"}`+"\n"+
			`{"id":"`+codexTitledID+`","thread_name":"Stale line written late","updated_at":"2026-11-08T17:30:00Z"}`+"\n"+
			`not json`+"\n"+
			`{"id":"dddddddd-0000-0000-0000-000000000004","thread_name":"Other session","updated_at":"2026-11-08T17:00:00Z"}`+"\n")

	files := Discover(dirs)
	if len(files) != 1 || files[0].Session["title"] != "Renamed thread" {
		t.Fatalf("discovered = %+v", files)
	}

	uploads := &fakeUploads{}
	if _, err := codexRunner(dirs, uploads, nil, nil).Sync(); err != nil {
		t.Fatal(err)
	}
	events := eventRecords(uploads)
	if len(events) != 2 {
		t.Fatalf("events = %v", events)
	}
	for _, event := range events {
		if event["session"].(map[string]any)["title"] != "Renamed thread" {
			t.Fatalf("event session = %v", event["session"])
		}
	}
	if got := titleRecords(uploads); len(got) != 1 || len(got[codexTitledID]) != 1 || got[codexTitledID][0] != "Renamed thread" {
		t.Fatalf("title records = %v", got)
	}
}

// A rename touches only the index, never the rollout, so a watcher that
// passes over an unchanged rollout must still ship the new name, once.
func TestCodexRenameShipsTheNewTitleWithoutRereadingTheRollout(t *testing.T) {
	t.Parallel()
	dirs, root := codexTitleFixture(t,
		`{"id":"`+codexTitledID+`","thread_name":"First name","updated_at":"2026-11-08T17:05:00Z"}`+"\n")
	state, err := OpenState(filepath.Join(t.TempDir(), "state.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	uploads := &fakeUploads{}
	runner := codexRunner(dirs, uploads, state, nil)
	runner.SkipUnchanged = true
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := titleRecords(uploads); len(got[codexTitledID]) != 1 || got[codexTitledID][0] != "First name" {
		t.Fatalf("first pass title records = %v", got)
	}

	appendIndex(t, root, `{"id":"`+codexTitledID+`","thread_name":"Renamed thread","updated_at":"2026-11-08T18:00:00Z"}`+"\n")
	uploads.batches = nil
	summary, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.LinesSelected != 0 || summary.TitlesShipped != 1 {
		t.Fatalf("rename pass summary = %+v", summary)
	}
	if got := titleRecords(uploads); len(got[codexTitledID]) != 1 || got[codexTitledID][0] != "Renamed thread" {
		t.Fatalf("rename pass title records = %v", got)
	}

	uploads.batches = nil
	if summary, err := runner.Sync(); err != nil || summary.TitlesShipped != 0 || len(uploads.batches) != 0 {
		t.Fatalf("idle pass summary = %+v err=%v batches=%v", summary, err, uploads.batches)
	}

	// A restarted uploader reads what it shipped from state, not memory.
	uploads.batches = nil
	restarted := codexRunner(dirs, uploads, state, nil)
	if summary, err := restarted.Sync(); err != nil || summary.TitlesShipped != 0 || len(uploads.batches) != 0 {
		t.Fatalf("restarted pass summary = %+v err=%v batches=%v", summary, err, uploads.batches)
	}
}

// Sessions shipped before titles were read are fully uploaded already; the
// first pass after the upgrade still names every one of them.
func TestCodexSessionsUploadedBeforeTitlesGetTheirTitleOnTheNextPass(t *testing.T) {
	t.Parallel()
	dirs, _ := codexTitleFixture(t, "")
	state, err := OpenState(filepath.Join(t.TempDir(), "state.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	uploads := &fakeUploads{}
	if _, err := codexRunner(dirs, uploads, state, nil).Sync(); err != nil {
		t.Fatal(err)
	}
	if got := titleRecords(uploads); len(got) != 0 {
		t.Fatalf("an unnamed session shipped a title: %v", got)
	}

	writePlain(t, filepath.Join(filepath.Dir(dirs.CodexSessions), "session_index.jsonl"),
		[]byte(`{"id":"`+codexTitledID+`","thread_name":"Named later","updated_at":"2026-11-09T10:00:00Z"}`+"\n"))
	uploads.batches = nil
	summary, err := codexRunner(dirs, uploads, state, nil).Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.LinesSelected != 0 || summary.TitlesShipped != 1 {
		t.Fatalf("summary = %+v", summary)
	}
	if got := titleRecords(uploads); len(got[codexTitledID]) != 1 || got[codexTitledID][0] != "Named later" {
		t.Fatalf("title records = %v", got)
	}
}
