package agentsessions

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A secret found in a stored conversation is masked in the warehouse and in the
// transcript it came from. These tests pin what the uploader then does: which
// kinds of source repair send nothing, and what goes up when the saved state is
// lost. Every value is made up.

const maskedSourceSession = "5a5a5a5a-0000-4000-8000-000000000001"

func maskedSourceLine(i int, text string) string {
	return fmt.Sprintf(`{"timestamp":"2026-01-02T03:04:%02dZ","step_index":%d,"text":%q}`+"\n", i, i, text)
}

type liveTranscript struct {
	tool string
	path string
	dirs Dirs
}

func liveTranscripts(root string) []liveTranscript {
	claude := filepath.Join(root, "claude")
	codex := filepath.Join(root, "codex", "sessions")
	argon := filepath.Join(root, "brain")
	return []liveTranscript{
		{ClaudeCodeTool, filepath.Join(claude, "proj", maskedSourceSession+".jsonl"), Dirs{ClaudeProjects: claude}},
		{CodexTool, filepath.Join(codex, "2026", "01", "02", "rollout-2026-01-02T03-04-00-"+maskedSourceSession+".jsonl"), Dirs{CodexSessions: codex}},
		{ArgonTool, filepath.Join(argon, maskedSourceSession, ".system_generated", "logs", argonTranscriptName), Dirs{ArgonSessions: argon}},
	}
}

func openTestState(t *testing.T) *State {
	t.Helper()
	state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { state.Close() })
	return state
}

func mustSync(t *testing.T, dirs Dirs, uploads *fakeUploads, state *State) Summary {
	t.Helper()
	// A new Runner each time is a restarted uploader: only the state file carries over.
	summary, err := codexRunner(dirs, uploads, state, nil).Sync()
	if err != nil {
		t.Fatal(err)
	}
	return summary
}

func shippedSeqs(batches [][]map[string]any) []string {
	var got []string
	for _, batch := range batches {
		for _, envelope := range batch {
			record := envelope["record"].(map[string]any)
			got = append(got, fmt.Sprintf("%v=%v", record["seq"], record["line"].(map[string]any)["text"]))
		}
	}
	return got
}

func overwriteInPlace(t *testing.T, path string, old, masked string) {
	t.Helper()
	if len(old) != len(masked) {
		t.Fatal("an in-place mask keeps the byte length")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	at := bytes.Index(data, []byte(old))
	if at < 0 {
		t.Fatal("nothing to mask")
	}
	handle, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if _, err := handle.WriteAt([]byte(masked), int64(at)); err != nil {
		t.Fatal(err)
	}
}

func appendText(t *testing.T, path, text string) {
	t.Helper()
	handle, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	if _, err := handle.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

func TestASameLengthInPlaceMaskOfALiveTranscriptShipsNothing(t *testing.T) {
	t.Parallel()
	for _, live := range liveTranscripts(t.TempDir()) {
		t.Run(live.tool, func(t *testing.T) {
			old, masked := "OLD-TEXT-0", "XXX-XXXX-X"
			writePlain(t, live.path, []byte(maskedSourceLine(0, "first")+maskedSourceLine(1, "say "+old+" now")+maskedSourceLine(2, "third")))
			state, uploads := openTestState(t), &fakeUploads{}
			if summary := mustSync(t, live.dirs, uploads, state); summary.LinesSelected != 3 {
				t.Fatalf("first pass = %+v", summary)
			}
			overwriteInPlace(t, live.path, old, masked)
			touch(t, live.path, time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC))
			if summary := mustSync(t, live.dirs, uploads, state); summary.LinesSelected != 0 || len(uploads.batches) != 1 {
				t.Fatalf("after the mask = %+v, batches = %d", summary, len(uploads.batches))
			}
			// The session goes on: only its new line is sent, under its own seq.
			appendText(t, live.path, maskedSourceLine(3, "fourth"))
			mustSync(t, live.dirs, uploads, state)
			if got := strings.Join(shippedSeqs(uploads.batches[1:]), ","); got != "3=fourth" {
				t.Fatalf("after the append shipped %s", got)
			}
			// Saved state lost: everything is sent again under the seqs it was
			// first sent with, so it lands on the same rows, and it is masked.
			resent := &fakeUploads{}
			mustSync(t, live.dirs, resent, openTestState(t))
			if got := strings.Join(shippedSeqs(resent.batches), ","); got != "0=first,1=say "+masked+" now,2=third,3=fourth" {
				t.Fatalf("resent %s", got)
			}
		})
	}
}

// Why a live transcript is masked at its own byte length: progress in a plain
// file is a byte offset, so a longer replacement moves every later line past it.
func TestALongerMaskOfALiveTranscriptWouldMisplaceLaterLines(t *testing.T) {
	t.Parallel()
	live := liveTranscripts(t.TempDir())[0]
	lines := func(text string) []byte {
		return []byte(maskedSourceLine(0, text) + maskedSourceLine(1, "second") + maskedSourceLine(2, "third"))
	}
	writePlain(t, live.path, lines("OLD"))
	state, uploads := openTestState(t), &fakeUploads{}
	mustSync(t, live.dirs, uploads, state)
	writePlain(t, live.path, lines("[A MUCH LONGER MARKER"+strings.Repeat(".", len(maskedSourceLine(2, "third")))+"]"))
	mustSync(t, live.dirs, uploads, state)
	if got := shippedSeqs(uploads.batches[1:]); len(got) == 0 || strings.HasPrefix(got[len(got)-1], "2=") {
		t.Fatalf("expected a line shipped again under another line's seq, got %v", got)
	}
}

func TestAReplacedCompressedRolloutWithTheSameLinesShipsNothing(t *testing.T) {
	t.Parallel()
	name := "rollout-2026-01-02T03-04-00-" + maskedSourceSession + ".jsonl.zst"
	for _, place := range []string{"sessions", "archived"} {
		t.Run(place, func(t *testing.T) {
			root := t.TempDir()
			dirs := Dirs{CodexSessions: filepath.Join(root, "sessions"), CodexArchivedSessions: filepath.Join(root, "archived_sessions")}
			path := filepath.Join(dirs.CodexSessions, "2026", "01", "02", name)
			if place == "archived" {
				path = filepath.Join(dirs.CodexArchivedSessions, name)
			}
			transcript := func(text string) []byte {
				return []byte(maskedSourceLine(0, "first") + maskedSourceLine(1, text) + maskedSourceLine(2, "third"))
			}
			writeZstd(t, path, transcript("say OLD now"))
			state, uploads := openTestState(t), &fakeUploads{}
			if summary := mustSync(t, dirs, uploads, state); summary.LinesSelected != 3 {
				t.Fatalf("first pass = %+v", summary)
			}
			before, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			masked := "say [REDACTED:made_up_kind] now, at another length"
			writeZstd(t, path+".new", transcript(masked))
			if err := os.Rename(path+".new", path); err != nil {
				t.Fatal(err)
			}
			after, err := os.Stat(path)
			if err != nil {
				t.Fatal(err)
			}
			if os.SameFile(before, after) {
				t.Fatal("the replacement must be a new inode")
			}
			if summary := mustSync(t, dirs, uploads, state); summary.LinesSelected != 0 || len(uploads.batches) != 1 {
				t.Fatalf("a replaced archive was sent again: %+v", summary)
			}
			resent := &fakeUploads{}
			mustSync(t, dirs, resent, openTestState(t))
			if got := strings.Join(shippedSeqs(resent.batches), ","); got != "0=first,1="+masked+",2=third" {
				t.Fatalf("resent %s", got)
			}
		})
	}
}

// A host that was off while the warehouse was masked still holds the old text.
// With its saved state it never sends a shipped line again, whatever Codex has
// done to the file since. Without that state it sends the old text again, under
// the same seqs: then only the storage boundary's own rules mask it.
func TestAnUnmaskedOfflineRolloutIsResentOnlyWhenStateIsLost(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dirs := Dirs{CodexSessions: filepath.Join(root, "sessions"), CodexArchivedSessions: filepath.Join(root, "archived_sessions")}
	name := "rollout-2026-01-02T03-04-00-" + maskedSourceSession + ".jsonl"
	live := filepath.Join(dirs.CodexSessions, "2026", "01", "02", name)
	old := []byte(maskedSourceLine(0, "first") + maskedSourceLine(1, "say OLD now"))
	writePlain(t, live, old)
	state, uploads := openTestState(t), &fakeUploads{}
	mustSync(t, dirs, uploads, state)
	touch(t, live, time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC))
	mustSync(t, dirs, uploads, state)
	if err := os.Remove(live); err != nil {
		t.Fatal(err)
	}
	writeZstd(t, live+".zst", old)
	mustSync(t, dirs, uploads, state)
	if err := os.Remove(live + ".zst"); err != nil {
		t.Fatal(err)
	}
	writeZstd(t, filepath.Join(dirs.CodexArchivedSessions, name+".zst"), old)
	mustSync(t, dirs, uploads, state)
	if len(uploads.batches) != 1 {
		t.Fatalf("shipped lines were sent again: %v", shippedSeqs(uploads.batches[1:]))
	}
	if err := state.Reset(); err != nil {
		t.Fatal(err)
	}
	mustSync(t, dirs, uploads, state)
	if got := strings.Join(shippedSeqs(uploads.batches[1:]), ","); got != "0=first,1=say OLD now" {
		t.Fatalf("with no saved state shipped %s", got)
	}
}
