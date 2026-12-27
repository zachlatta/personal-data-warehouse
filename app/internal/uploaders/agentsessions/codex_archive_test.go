package agentsessions

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

const (
	codexLive     = "rollout-2026-11-08T12-01-58-aaaaaaaa-0000-0000-0000-000000000001.jsonl"
	codexArchived = "rollout-2026-11-26T13-38-27-bbbbbbbb-0000-0000-0000-000000000002.jsonl"
	codexOld      = "rollout-2026-10-16T21-47-26-cccccccc-0000-0000-0000-000000000003.jsonl"
)

func writeZstd(t *testing.T, path string, data []byte) {
	t.Helper()
	encoder, err := zstd.NewWriter(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, encoder.EncodeAll(data, nil), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writePlain(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func touch(t *testing.T, path string, at time.Time) {
	t.Helper()
	if err := os.Chtimes(path, at, at); err != nil {
		t.Fatal(err)
	}
}

func codexRunner(dirs Dirs, uploads *fakeUploads, state *State, observed *[]ingestclient.SourceObservation) *Runner {
	return &Runner{
		Account: "z@x", Device: "porygon",
		Dirs:   dirs,
		Upload: uploads.upload, Logger: &common.RecordingLogger{}, State: state,
		Observe: func(o ingestclient.SourceObservation) (map[string]any, error) {
			if observed != nil {
				*observed = append(*observed, o)
			}
			return nil, nil
		},
		Now: func() time.Time { return time.Date(2026, 11, 29, 21, 0, 0, 0, time.UTC) },
	}
}

func shippedSessions(uploads *fakeUploads) map[string]int {
	got := map[string]int{}
	for _, batch := range uploads.batches {
		for _, record := range batch {
			got[record["record"].(map[string]any)["session_id"].(string)]++
		}
	}
	return got
}

// Newer Codex releases zstd-compress a settled rollout in place
// (".jsonl.zst") and move an archived one to ~/.codex/archived_sessions. On
// porygon every rollout in ~/.codex/sessions was compressed by 2026-11-26, so
// once the last plain one was archived the uploader discovered no Codex
// transcript at all: the C11 observation stopped (codex/porygon read
// `unknown` from 2026-11-26 18:39Z) and 11 sessions that only ever existed
// archived and compressed never reached PDW.
func TestCodexCompressedAndArchivedRolloutsAreShippedAndObserved(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	sessions := filepath.Join(root, "sessions")
	archived := filepath.Join(root, "archived_sessions")
	live := filepath.Join(sessions, "2026", "11", "08", codexLive+".zst")
	writeZstd(t, live, []byte(`{"timestamp":"2026-11-08T17:02:00Z"}`+"\n"+`{"timestamp":"2026-11-08T17:03:00Z"}`+"\n"))
	newest := filepath.Join(archived, codexArchived+".zst")
	writeZstd(t, newest, []byte(`{"timestamp":"2026-11-26T18:38:34.403Z"}`+"\n"))
	old := filepath.Join(archived, codexOld)
	writePlain(t, old, []byte(`{"timestamp":"2026-10-17T01:47:30Z"}`+"\n"))
	touch(t, live, time.Date(2026, 11, 26, 18, 0, 0, 0, time.UTC))
	touch(t, newest, time.Date(2026, 11, 26, 18, 40, 0, 0, time.UTC))
	touch(t, old, time.Date(2026, 10, 17, 1, 48, 0, 0, time.UTC))

	var observed []ingestclient.SourceObservation
	uploads := &fakeUploads{}
	runner := codexRunner(Dirs{CodexSessions: sessions, CodexArchivedSessions: archived}, uploads, nil, &observed)
	summary, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if summary.LinesSelected != 4 {
		t.Fatalf("summary = %+v", summary)
	}
	got := shippedSessions(uploads)
	if got["aaaaaaaa-0000-0000-0000-000000000001"] != 2 || got["bbbbbbbb-0000-0000-0000-000000000002"] != 1 ||
		got["cccccccc-0000-0000-0000-000000000003"] != 1 {
		t.Fatalf("shipped = %v", got)
	}
	if len(observed) != 1 || observed[0].Pipeline != CodexTool || observed[0].Scope != "z@x/porygon" ||
		observed[0].NewestID != "bbbbbbbb-0000-0000-0000-000000000002" ||
		observed[0].NewestAt != "2026-11-26T18:38:34.403000+00:00" {
		t.Fatalf("observed = %+v", observed)
	}
}

// Compressing or archiving a rollout does not make it a new transcript: the
// uploader's progress is keyed by the live path Codex first wrote, so a
// rollout already shipped is not shipped again, and lines it never shipped
// before Codex compressed it still go up, with their absolute sequence.
func TestCodexProgressFollowsARolloutThroughCompressionAndArchive(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	sessions := filepath.Join(root, "sessions")
	archived := filepath.Join(root, "archived_sessions")
	dirs := Dirs{CodexSessions: sessions, CodexArchivedSessions: archived}
	state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	livePath := filepath.Join(sessions, "2026", "11", "08", codexLive)
	two := []byte(`{"timestamp":"2026-11-08T17:02:00Z"}` + "\n" + `{"timestamp":"2026-11-08T17:03:00Z"}` + "\n")
	writePlain(t, livePath, two)
	uploads := &fakeUploads{}
	if summary, err := codexRunner(dirs, uploads, state, nil).Sync(); err != nil || summary.LinesSelected != 2 {
		t.Fatalf("live summary = %+v, err = %v", summary, err)
	}

	// Codex compresses it in place.
	if err := os.Remove(livePath); err != nil {
		t.Fatal(err)
	}
	writeZstd(t, livePath+".zst", two)
	if summary, err := codexRunner(dirs, uploads, state, nil).Sync(); err != nil || summary.LinesSelected != 0 {
		t.Fatalf("compressed summary = %+v, err = %v", summary, err)
	}

	// Then archives it, after one more line was written before compression.
	if err := os.Remove(livePath + ".zst"); err != nil {
		t.Fatal(err)
	}
	three := append(append([]byte{}, two...), []byte(`{"timestamp":"2026-11-08T17:04:00Z"}`+"\n")...)
	writeZstd(t, filepath.Join(archived, codexLive+".zst"), three)
	summary, err := codexRunner(dirs, uploads, state, nil).Sync()
	if err != nil || summary.LinesSelected != 1 {
		t.Fatalf("archived summary = %+v, err = %v", summary, err)
	}
	last := uploads.batches[len(uploads.batches)-1][0]["record"].(map[string]any)
	if last["seq"].(float64) != 2 {
		t.Fatalf("the unshipped line keeps its absolute sequence, got %v", last["seq"])
	}
}

// Codex rewrites a rollout as it compresses it: every line gains an
// "ordinal" field, so the bytes grow while the lines keep their order and
// count. Resuming the compressed copy at the live file's byte offset landed
// mid-line on 2026-11-29 and shipped later lines under seqs a few lines too
// high. The resume point is the shipped line count.
func TestCodexResumesARewrittenCompressedRolloutByLineNotByte(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	sessions := filepath.Join(root, "sessions")
	archived := filepath.Join(root, "archived_sessions")
	dirs := Dirs{CodexSessions: sessions, CodexArchivedSessions: archived}
	state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()

	livePath := filepath.Join(sessions, "2026", "08", "14", codexLive)
	writePlain(t, livePath, []byte(`{"timestamp":"2026-08-14T23:29:20Z","type":"session_meta"}`+"\n"+
		`{"timestamp":"2026-08-14T23:30:00Z","type":"a"}`+"\n"))
	uploads := &fakeUploads{}
	if summary, err := codexRunner(dirs, uploads, state, nil).Sync(); err != nil || summary.LinesSelected != 2 {
		t.Fatalf("live summary = %+v, err = %v", summary, err)
	}
	if err := os.Remove(livePath); err != nil {
		t.Fatal(err)
	}
	writeZstd(t, filepath.Join(archived, codexLive+".zst"), []byte(
		`{"timestamp":"2026-08-14T23:29:20Z","ordinal":0,"type":"session_meta","padding":"xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}`+"\n"+
			`{"timestamp":"2026-08-14T23:30:00Z","ordinal":1,"type":"a"}`+"\n"+
			`{"timestamp":"2026-08-14T23:31:00Z","ordinal":2,"type":"b"}`+"\n"))
	summary, err := codexRunner(dirs, uploads, state, nil).Sync()
	if err != nil || summary.LinesSelected != 1 || summary.LinesSkipped != 0 {
		t.Fatalf("rewritten summary = %+v, err = %v", summary, err)
	}
	record := uploads.batches[len(uploads.batches)-1][0]["record"].(map[string]any)
	line := record["line"].(map[string]any)
	if record["seq"].(float64) != 2 || line["type"] != "b" || line["ordinal"].(float64) != 2 {
		t.Fatalf("the one unshipped line keeps its own seq: %v", record)
	}
	// Caught up: the next pass ships nothing.
	if summary, err := codexRunner(dirs, uploads, state, nil).Sync(); err != nil || summary.LinesSelected != 0 {
		t.Fatalf("third summary = %+v, err = %v", summary, err)
	}
}

// A rollout present both live and as a compressed copy is one transcript:
// the live file, the only one Codex still appends to, is read.
func TestCodexReadsOneCopyOfARolloutPresentTwice(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	sessions := filepath.Join(root, "sessions")
	livePath := filepath.Join(sessions, "2026", "11", "08", codexLive)
	writePlain(t, livePath, []byte(`{"timestamp":"2026-11-08T17:02:00Z"}`+"\n"))
	writeZstd(t, livePath+".zst", []byte(`{"timestamp":"2026-11-08T17:02:00Z"}`+"\n"))
	files := Discover(Dirs{CodexSessions: sessions})
	if len(files) != 1 || files[0].Path != livePath {
		t.Fatalf("files = %+v", files)
	}
}

func TestCodexArchivedSessionsDefaultBesideSessionsAndFollowItsSwitch(t *testing.T) {
	t.Parallel()
	dirs := DirsFromEnv(func(string) string { return "" })
	if dirs.CodexArchivedSessions != common.ExpandUser("~/.codex/archived_sessions") {
		t.Fatalf("archived = %q", dirs.CodexArchivedSessions)
	}
	env := map[string]string{"AGENT_SESSIONS_CODEX_SESSIONS_DIR": "/srv/codex-home/sessions/"}
	dirs = DirsFromEnv(func(name string) string { return env[name] })
	if dirs.CodexArchivedSessions != "/srv/codex-home/archived_sessions" {
		t.Fatalf("archived beside a moved sessions dir = %q", dirs.CodexArchivedSessions)
	}
	root := t.TempDir()
	writePlain(t, filepath.Join(root, "archived", codexOld), []byte(`{"timestamp":"2026-10-17T01:47:30Z"}`+"\n"))
	if files := Discover(Dirs{CodexArchivedSessions: filepath.Join(root, "archived")}); len(files) != 0 {
		t.Fatalf("Codex disabled (no sessions root) must not read its archive: %+v", files)
	}
}
