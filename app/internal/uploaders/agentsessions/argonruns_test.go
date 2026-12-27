package agentsessions

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	_ "modernc.org/sqlite"
)

// Intelligence's V2 runner copies each run's agy full transcript to
// <transcripts>/.intelligence/antigravity-sessions/intelligence-run-<run>-<session>/
// .system_generated/logs/transcript_full.jsonl (directories 0700, file 0600,
// one link). Every value below is synthetic.
const (
	testRunA    = "0a0a0a0a-1111-4222-8333-444444444444"
	testRunB    = "0b0b0b0b-1111-4222-8333-444444444444"
	testSession = "5e55e55e-aaaa-4bbb-8ccc-dddddddddddd"
)

func runDir(run, session string) string { return "intelligence-run-" + run + "-" + session }

// exportRoot makes a private export root under a real (symlink-free) temp
// directory, the way the runner leaves it.
func exportRoot(t *testing.T) string {
	t.Helper()
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(base, ".intelligence", "antigravity-sessions")
	if err := os.MkdirAll(root, 0o700); err != nil {
		t.Fatal(err)
	}
	return root
}

// writeExport writes a session's full transcript with the runner's modes.
func writeExport(t *testing.T, root, name, content string) string {
	t.Helper()
	logs := filepath.Join(root, name, ".system_generated", "logs")
	if err := os.MkdirAll(logs, 0o700); err != nil {
		t.Fatal(err)
	}
	for d := logs; d != root; d = filepath.Dir(d) {
		if err := os.Chmod(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(logs, argonTranscriptName)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// replaceExport is the runner's checkpoint: a fresh copy renamed into place.
func replaceExport(t *testing.T, path, content string) {
	t.Helper()
	tmp := filepath.Join(filepath.Dir(path), ".copy-test")
	if err := os.WriteFile(tmp, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(tmp, path); err != nil {
		t.Fatal(err)
	}
}

func exportIDs(files []SessionFile) []string {
	var ids []string
	for _, f := range files {
		ids = append(ids, f.Tool+":"+f.SessionID)
	}
	return ids
}

func TestDiscoverArgonRunExportsTakesOnlyTheExactRunQualifiedFullTranscript(t *testing.T) {
	root := exportRoot(t)
	good := runDir(testRunA, testSession)
	writeExport(t, root, good, "{}\n")
	// Its siblings in the session directory are not the authoritative stream.
	logs := filepath.Join(root, good, ".system_generated", "logs")
	os.WriteFile(filepath.Join(logs, "transcript.jsonl"), []byte("{}\n"), 0o600)
	os.MkdirAll(filepath.Join(logs, "chunks"), 0o700)
	os.WriteFile(filepath.Join(logs, "chunks", "0.jsonl"), []byte("{}\n"), 0o600)
	// Names that are not exactly intelligence-run-<lower uuid>-<lower uuid>.
	for _, name := range []string{
		"intelligence-run-" + strings.ToUpper(testRunA) + "-" + testSession,
		"intelligence-run-" + testRunA + "-" + testSession + "-x",
		"intelligence-run-" + testRunA,
		"x-intelligence-run-" + testRunA + "-" + testSession,
		testSession,
		"intelligence-run-" + testRunA + "-not-a-uuid",
	} {
		writeExport(t, root, name, "{}\n")
	}
	// A session directory with only the truncated transcript has no session.
	other := runDir(testRunB, testSession)
	os.MkdirAll(filepath.Join(root, other, ".system_generated", "logs"), 0o700)
	os.WriteFile(filepath.Join(root, other, ".system_generated", "logs", "transcript.jsonl"), []byte("{}\n"), 0o600)
	// Nor does a file at the root.
	os.WriteFile(filepath.Join(root, "transcript_full.jsonl"), []byte("{}\n"), 0o600)

	files := Discover(Dirs{ArgonRunExports: root})
	if got := strings.Join(exportIDs(files), ","); got != ArgonTool+":"+good {
		t.Fatalf("Discover = %v, want only %s", got, good)
	}
	f := files[0]
	if f.Path != filepath.Join(logs, argonTranscriptName) {
		t.Fatalf("path = %q", f.Path)
	}
	want := map[string]any{
		"origin":              ArgonRunOrigin,
		"intelligence_run_id": testRunA,
		"native_session_id":   testSession,
	}
	if len(f.Session) != len(want) {
		t.Fatalf("session = %v, want %v", f.Session, want)
	}
	for k, v := range want {
		if f.Session[k] != v {
			t.Fatalf("session[%s] = %v, want %v", k, f.Session[k], v)
		}
	}
}

func TestDiscoverArgonRunExportsRefusesLinksSpecialFilesAndLoosePermissions(t *testing.T) {
	root := exportRoot(t)
	outside := t.TempDir()
	secret := filepath.Join(outside, "secret.jsonl")
	os.WriteFile(secret, []byte("{\"secret\":1}\n"), 0o600)

	// 1. The transcript itself is a symlink.
	n1 := runDir(testRunA, "11111111-aaaa-4bbb-8ccc-dddddddddddd")
	p1 := writeExport(t, root, n1, "{}\n")
	os.Remove(p1)
	os.Symlink(secret, p1)
	// 2. The session directory is a symlink to a well-formed session elsewhere.
	n2 := runDir(testRunA, "22222222-aaaa-4bbb-8ccc-dddddddddddd")
	elsewhere := exportRoot(t)
	writeExport(t, elsewhere, n2, "{}\n")
	os.Symlink(filepath.Join(elsewhere, n2), filepath.Join(root, n2))
	// 3. .system_generated is a symlink.
	n3 := runDir(testRunA, "33333333-aaaa-4bbb-8ccc-dddddddddddd")
	writeExport(t, elsewhere, n3, "{}\n")
	os.MkdirAll(filepath.Join(root, n3), 0o700)
	os.Symlink(filepath.Join(elsewhere, n3, ".system_generated"), filepath.Join(root, n3, ".system_generated"))
	// 4. A hard link (two links).
	n4 := runDir(testRunA, "44444444-aaaa-4bbb-8ccc-dddddddddddd")
	p4 := writeExport(t, root, n4, "{}\n")
	if err := os.Link(p4, filepath.Join(root, n4, "alias.jsonl")); err != nil {
		t.Fatal(err)
	}
	// 5. A FIFO in the file's place.
	n5 := runDir(testRunA, "55555555-aaaa-4bbb-8ccc-dddddddddddd")
	p5 := writeExport(t, root, n5, "{}\n")
	os.Remove(p5)
	if err := syscall.Mkfifo(p5, 0o600); err != nil {
		t.Fatal(err)
	}
	// 6. A transcript others can read was not written by the runner.
	n6 := runDir(testRunA, "66666666-aaaa-4bbb-8ccc-dddddddddddd")
	p6 := writeExport(t, root, n6, "{}\n")
	os.Chmod(p6, 0o644)
	// 7. A session directory others can write.
	n7 := runDir(testRunA, "77777777-aaaa-4bbb-8ccc-dddddddddddd")
	writeExport(t, root, n7, "{}\n")
	os.Chmod(filepath.Join(root, n7), 0o777)
	// 8. A directory in place of the transcript.
	n8 := runDir(testRunA, "88888888-aaaa-4bbb-8ccc-dddddddddddd")
	p8 := writeExport(t, root, n8, "{}\n")
	os.Remove(p8)
	os.Mkdir(p8, 0o700)
	// 9. The one good session.
	good := runDir(testRunA, "99999999-aaaa-4bbb-8ccc-dddddddddddd")
	writeExport(t, root, good, "{}\n")

	files := Discover(Dirs{ArgonRunExports: root})
	if got := strings.Join(exportIDs(files), ","); got != ArgonTool+":"+good {
		t.Fatalf("Discover = %v, want only %s", got, good)
	}
}

func TestDiscoverArgonRunExportsRefusesASymlinkedOrSharedRootOrParent(t *testing.T) {
	root := exportRoot(t)
	writeExport(t, root, runDir(testRunA, testSession), "{}\n")
	if got := len(Discover(Dirs{ArgonRunExports: root})); got != 1 {
		t.Fatalf("baseline found %d", got)
	}

	// The root named through a symlink.
	link := filepath.Join(t.TempDir(), "link")
	os.Symlink(root, link)
	if got := Discover(Dirs{ArgonRunExports: link}); len(got) != 0 {
		t.Fatalf("a symlinked root must be refused, got %v", exportIDs(got))
	}
	// A parent of the root that is a symlink.
	parentLink := filepath.Join(t.TempDir(), "parent")
	os.Symlink(filepath.Dir(root), parentLink)
	if got := Discover(Dirs{ArgonRunExports: filepath.Join(parentLink, filepath.Base(root))}); len(got) != 0 {
		t.Fatalf("a symlinked parent must be refused, got %v", exportIDs(got))
	}
	// A relative root is never resolved against the working directory.
	if got := Discover(Dirs{ArgonRunExports: "relative/antigravity-sessions"}); len(got) != 0 {
		t.Fatalf("a relative root must be refused, got %v", exportIDs(got))
	}
	// A root others can write.
	os.Chmod(root, 0o777)
	if got := Discover(Dirs{ArgonRunExports: root}); len(got) != 0 {
		t.Fatalf("a world-writable root must be refused, got %v", exportIDs(got))
	}
	os.Chmod(root, 0o700)
	if err := ArgonRunExportRootProblem(root); err != nil {
		t.Fatalf("a private root has no problem, got %v", err)
	}
	if err := ArgonRunExportRootProblem(link); err == nil {
		t.Fatal("a symlinked root must be reported")
	}
}

// Two runs and a native session share one UUID: three sessions, none of which
// takes another's metadata, and a native directory named like an export is
// not read as native.
func TestArgonRunExportsAndNativeSessionsSharingAUUIDStayApart(t *testing.T) {
	root := exportRoot(t)
	writeExport(t, root, runDir(testRunA, testSession), "{}\n")
	writeExport(t, root, runDir(testRunB, testSession), "{}\n")
	// Something beside the export root that looks like agy's metadata.
	makeSummaries(t, filepath.Dir(root), testSession, "Native Title", "file:///native/repo")
	os.MkdirAll(filepath.Join(filepath.Dir(root), "annotations"), 0o700)
	os.WriteFile(filepath.Join(filepath.Dir(root), "annotations", testSession+".pbtxt"), []byte("title:\"Native\"\n"), 0o600)

	agy := t.TempDir()
	brain := filepath.Join(agy, "brain")
	for _, name := range []string{testSession, runDir(testRunA, testSession)} {
		logs := filepath.Join(brain, name, ".system_generated", "logs")
		os.MkdirAll(logs, 0o755)
		os.WriteFile(filepath.Join(logs, argonTranscriptName), []byte("{}\n"), 0o644)
	}
	makeSummaries(t, agy, testSession, "Native Title", "file:///native/repo")

	files := Discover(Dirs{ArgonSessions: brain, ArgonRunExports: root})
	got := exportIDs(files)
	slices.Sort(got)
	want := []string{
		ArgonTool + ":" + testSession,
		ArgonTool + ":" + runDir(testRunA, testSession),
		ArgonTool + ":" + runDir(testRunB, testSession),
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("Discover = %v, want %v", got, want)
	}
	paths := map[string]bool{}
	for _, f := range files {
		paths[f.key()] = true
	}
	if len(paths) != 3 {
		t.Fatalf("each session needs its own progress key, got %v", paths)
	}

	uploads := &fakeUploads{}
	runner := &Runner{
		Account: "z@x", Device: "host-a",
		Dirs:   Dirs{ArgonSessions: brain, ArgonRunExports: root},
		Upload: uploads.upload, Logger: &common.RecordingLogger{},
		Now: func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) },
	}
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	bySession := map[string]map[string]any{}
	for _, batch := range uploads.batches {
		for _, envelope := range batch {
			record := envelope["record"].(map[string]any)
			session, _ := record["session"].(map[string]any)
			bySession[record["session_id"].(string)] = session
		}
	}
	if len(bySession) != 3 {
		t.Fatalf("uploaded sessions = %v", bySession)
	}
	if bySession[testSession]["title"] != "Native Title" {
		t.Fatalf("the native session keeps its own metadata, got %v", bySession[testSession])
	}
	for _, run := range []string{testRunA, testRunB} {
		session := bySession[runDir(run, testSession)]
		if session["intelligence_run_id"] != run || session["native_session_id"] != testSession || session["origin"] != ArgonRunOrigin {
			t.Fatalf("export %s session = %v", run, session)
		}
		for _, key := range []string{"title", "cwd", "parent_session_id"} {
			if _, ok := session[key]; ok {
				t.Fatalf("export %s took %s from a native session: %v", run, key, session)
			}
		}
	}
}

func makeSummaries(t *testing.T, dir, id, title, workspace string) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(dir, "conversation_summaries.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE conversation_summaries (conversation_id TEXT PRIMARY KEY, title TEXT,
		workspace_uris TEXT, parent_conversation_id TEXT, nesting_depth INTEGER)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO conversation_summaries VALUES (?, ?, ?, 'parent-x', 1)`, id, title, `["`+workspace+`"]`); err != nil {
		t.Fatal(err)
	}
}

// The root is where the runner puts it, in this user's home, with no setting:
// one that used to name it changes nothing.
func TestDirsFromEnvReadsTheStandardArgonRunExportsUnlessArgonIsOff(t *testing.T) {
	home, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", home)
	standard := filepath.Join(home, ".intelligence", "antigravity-sessions")
	for name, old := range map[string]string{"absent": "", "elsewhere": "/srv/t/exports"} {
		env := func(key string) string {
			if key == "AGENT_SESSIONS_ARGON_RUN_EXPORTS_DIR" {
				return old
			}
			return ""
		}
		if got := DirsFromEnv(env).ArgonRunExports; got != standard {
			t.Fatalf("with the retired setting %s: %q, want %q", name, got, standard)
		}
	}

	if err := os.MkdirAll(standard, 0o700); err != nil {
		t.Fatal(err)
	}
	export := runDir(testRunA, testSession)
	writeExport(t, standard, export, "{}\n")
	if got := strings.Join(exportIDs(Discover(DirsFromEnv(func(string) string { return "" }))), ","); got != ArgonTool+":"+export {
		t.Fatalf("Discover = %q, want the export", got)
	}

	t.Setenv("AGENT_SESSIONS_ARGON_SESSIONS_DIR", "")
	if dirs := DirsFromEnv(os.Getenv); dirs.ArgonSessions != "" || dirs.ArgonRunExports != "" {
		t.Fatalf("blanking the Argon root disables every Argon root, got %+v", dirs)
	}
}

func exportRunner(root string, uploads *fakeUploads, state *State) *Runner {
	return &Runner{
		Account: "z@x", Device: "host-a",
		Dirs:   Dirs{ArgonRunExports: root},
		Upload: uploads.upload, Logger: &common.RecordingLogger{}, State: state,
		Now: func() time.Time { return time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC) },
	}
}

func shippedSteps(uploads *fakeUploads, from int) []string {
	var out []string
	for _, batch := range uploads.batches[from:] {
		for _, envelope := range batch {
			record := envelope["record"].(map[string]any)
			line := record["line"].(map[string]any)
			out = append(out, record["session_id"].(string)+"#"+line["n"].(string))
		}
	}
	return out
}

func TestArgonRunExportAppendCheckpointRestartAndReplay(t *testing.T) {
	root := exportRoot(t)
	name := runDir(testRunA, testSession)
	path := writeExport(t, root, name, `{"n":"0"}`+"\n"+`{"n":"1"}`+"\n")
	state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state.Close()
	uploads := &fakeUploads{}
	if _, err := exportRunner(root, uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shippedSteps(uploads, 0), ","); got != name+"#0,"+name+"#1" {
		t.Fatalf("first pass = %s", got)
	}
	if uploads.batches[0][0]["record_type"] != "argon_event" {
		t.Fatalf("record_type = %v", uploads.batches[0][0]["record_type"])
	}

	// Append in place.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.WriteString(`{"n":"2"}` + "\n")
	f.Close()
	if _, err := exportRunner(root, uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shippedSteps(uploads, 1), ","); got != name+"#2" {
		t.Fatalf("append pass = %s", got)
	}

	// A checkpoint renames a longer copy of the same stream into place.
	replaceExport(t, path, `{"n":"0"}`+"\n"+`{"n":"1"}`+"\n"+`{"n":"2"}`+"\n"+`{"n":"3"}`+"\n")
	if _, err := exportRunner(root, uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shippedSteps(uploads, 2), ","); got != name+"#3" {
		t.Fatalf("checkpoint pass = %s", got)
	}
	record := uploads.batches[2][0]["record"].(map[string]any)
	if record["seq"].(float64) != 3 {
		t.Fatalf("seq after a checkpoint = %v", record["seq"])
	}

	// A restart with the same state ships nothing new.
	before := len(uploads.batches)
	if _, err := exportRunner(root, uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if len(uploads.batches) != before {
		t.Fatalf("a restart re-shipped %v", shippedSteps(uploads, before))
	}

	// A copy whose bytes no longer end a line at the shipped offset is not
	// the stream that was shipped: it is replayed from its start, and the
	// warehouse dedupes by session and step.
	replaceExport(t, path, `{"n":"0","x":1}`+"\n"+`{"n":"1"}`+"\n"+`{"n":"2"}`+"\n"+`{"n":"3"}`+"\n"+`{"n":"4"}`+"\n")
	runner := exportRunner(root, uploads, state)
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shippedSteps(uploads, before), ","); got != strings.Join([]string{name + "#0", name + "#1", name + "#2", name + "#3", name + "#4"}, ",") {
		t.Fatalf("replay = %s", got)
	}
	if !strings.Contains(strings.Join(runner.Logger.(*common.RecordingLogger).Warnings, "\n"), "replaying") {
		t.Fatalf("a replay must be logged, warnings = %v", runner.Logger.(*common.RecordingLogger).Warnings)
	}

	// A shorter copy (truncation) replays from the start as well.
	replaceExport(t, path, `{"n":"0"}`+"\n")
	before = len(uploads.batches)
	if _, err := exportRunner(root, uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shippedSteps(uploads, before), ","); got != name+"#0" {
		t.Fatalf("truncated replay = %s", got)
	}

	// Disabled: nothing is read, whatever is on disk.
	f, _ = os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	f.WriteString(`{"n":"9"}` + "\n")
	f.Close()
	before = len(uploads.batches)
	if _, err := exportRunner("", uploads, state).Sync(); err != nil {
		t.Fatal(err)
	}
	if len(uploads.batches) != before {
		t.Fatalf("a disabled root shipped %v", shippedSteps(uploads, before))
	}
}

// Discovery and the read are separate opens: a path swapped between them is
// checked again when it is read.
func TestArgonRunExportIsCheckedAgainWhenRead(t *testing.T) {
	root := exportRoot(t)
	name := runDir(testRunA, testSession)
	path := writeExport(t, root, name, `{"n":"0"}`+"\n")
	files := Discover(Dirs{ArgonRunExports: root})
	if len(files) != 1 {
		t.Fatalf("Discover = %v", exportIDs(files))
	}

	secret := filepath.Join(t.TempDir(), "secret.jsonl")
	os.WriteFile(secret, []byte(`{"n":"secret"}`+"\n"), 0o600)
	os.Remove(path)
	os.Symlink(secret, path)
	if f, err := openSessionFile(files[0]); err == nil {
		f.Close()
		t.Fatal("a transcript swapped for a symlink must not open")
	}

	// The root's parent swapped for a symlink to a look-alike tree.
	os.Remove(path)
	writeExport(t, root, name, `{"n":"0"}`+"\n")
	parent := filepath.Dir(root)
	moved := parent + ".moved"
	if err := os.Rename(parent, moved); err != nil {
		t.Fatal(err)
	}
	os.Symlink(moved, parent)
	if f, err := openSessionFile(files[0]); err == nil {
		f.Close()
		t.Fatal("a root reached through a swapped parent must not open")
	}
	uploads := &fakeUploads{}
	if _, err := exportRunner(root, uploads, nil).Sync(); err != nil {
		t.Fatal(err)
	}
	if len(uploads.batches) != 0 {
		t.Fatalf("a swapped parent shipped %v", shippedSteps(uploads, 0))
	}
}

// The runner's warning names a root it cannot use, so a refused
// root is not a silently empty source.
func TestRunnerWarnsOnceAboutAnUnusableExportRoot(t *testing.T) {
	root := exportRoot(t)
	os.Chmod(root, 0o755)
	runner := exportRunner(root, &fakeUploads{}, nil)
	for range 2 {
		if _, err := runner.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	warnings := runner.Logger.(*common.RecordingLogger).Warnings
	count := 0
	for _, w := range warnings {
		if strings.Contains(w, "Argon run export root") {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("warnings = %v, want one about the export root", warnings)
	}
	// A root that does not exist yet (the runner has copied nothing) is quiet.
	quiet := exportRunner(filepath.Join(filepath.Dir(root), "missing"), &fakeUploads{}, nil)
	if _, err := quiet.Sync(); err != nil {
		t.Fatal(err)
	}
	if w := quiet.Logger.(*common.RecordingLogger).Warnings; len(w) != 0 {
		t.Fatalf("a missing root warned: %v", w)
	}
}
