package agentsessions

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

// A resident watcher passes every couple of seconds over thousands of
// transcripts; only the ones that grew may cost a state lookup and a read.
func TestRunnerSkipsTranscriptsWhoseSizeAndMtimeDidNotMove(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	transcript := filepath.Join(root, "6f1a2b3c-1111-2222-3333-444444444444.jsonl")
	os.WriteFile(transcript, []byte("{\"a\":1}\n"), 0o644)
	os.WriteFile(filepath.Join(root, "idle.jsonl"), []byte("{\"a\":0}\n"), 0o644)
	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := newRunner(t, root, uploads, state)
	runner.SkipUnchanged = true

	if summary, err := runner.Sync(); err != nil || summary.LinesSelected != 2 || summary.FilesUnchanged != 0 {
		t.Fatalf("first pass = %+v, %v", summary, err)
	}
	summary, err := runner.Sync()
	if err != nil || summary.FilesUnchanged != 2 || summary.LinesSelected != 0 || len(uploads.batches) != 1 {
		t.Fatalf("an idle pass must skip both files: %+v, %v, batches=%d", summary, err, len(uploads.batches))
	}

	f, _ := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0o644)
	f.WriteString("{\"a\":2}\n")
	f.Close()
	summary, err = runner.Sync()
	if err != nil || summary.LinesSelected != 1 || summary.FilesUnchanged != 1 {
		t.Fatalf("the grown file must be read, the idle one skipped: %+v, %v", summary, err)
	}
	if got := uploads.batches[1][0]["record"].(map[string]any)["seq"].(float64); got != 1 {
		t.Fatalf("appended line seq = %v", got)
	}
}

func TestRunnerRereadsAFileWhoseUploadFailed(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.jsonl"), []byte("{\"a\":1}\n"), 0o644)
	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	fail := true
	runner := newRunner(t, root, uploads, state)
	runner.SkipUnchanged = true
	runner.Upload = func(gz []byte, at time.Time) (ingestclient.StoredObject, error) {
		if fail {
			return ingestclient.StoredObject{}, errors.New("app unreachable")
		}
		return uploads.upload(gz, at)
	}
	if _, err := runner.Sync(); err == nil {
		t.Fatal("the failed upload must surface")
	}
	fail = false
	summary, err := runner.Sync()
	if err != nil || summary.LinesSelected != 1 || len(uploads.batches) != 1 {
		t.Fatalf("a file whose lines never uploaded must not be remembered as unchanged: %+v, %v", summary, err)
	}
}

func TestRunnerRereadsAFileItDeferredAtTheLimit(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.jsonl"), []byte("{\"n\":1}\n{\"n\":2}\n{\"n\":3}\n"), 0o644)
	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := newRunner(t, root, uploads, state)
	runner.SkipUnchanged = true
	runner.Limit = 2
	runner.Sync()
	summary, err := runner.Sync()
	if err != nil || summary.LinesSelected != 1 {
		t.Fatalf("the deferred line must ship on the next pass: %+v, %v", summary, err)
	}
}

func TestRunnerSkipsAnUnchangedOpenClawStore(t *testing.T) {
	t.Parallel()
	db, dirs := newOpenClawStore(t, t.TempDir())
	addEvent(t, db, "sess-1", 0, `{"type":"message","n":0}`)
	addEvent(t, db, "sess-1", 1, `{"type":"message","n":1}`)
	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	runner := storeRunner(t, dirs, &fakeUploads{}, state)
	runner.SkipUnchanged = true
	first, err := runner.Sync()
	if err != nil || first.LinesSelected != 2 {
		t.Fatalf("first pass = %+v, %v", first, err)
	}
	second, err := runner.Sync()
	if err != nil || second.LinesSelected != 0 || second.FilesUnchanged != 1 {
		t.Fatalf("an untouched store must be skipped whole: %+v, %v", second, err)
	}
	addEvent(t, db, "sess-1", 2, `{"type":"message","n":2}`)
	third, err := runner.Sync()
	if err != nil || third.LinesSelected != 1 {
		t.Fatalf("a store that changed must be read: %+v, %v", third, err)
	}
}

func TestRunnerWatchQuietWhenIdle(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "a.jsonl"), []byte("{\"a\":1}\n"), 0o644)
	logger := &common.RecordingLogger{}
	runner := newRunner(t, root, &fakeUploads{}, nil)
	runner.Logger = logger
	runner.SkipUnchanged = true
	runner.Sync()
	before := len(logger.Infos)
	runner.Sync()
	if len(logger.Infos) != before {
		t.Fatalf("an idle watch pass must not log: %v", logger.Infos[before:])
	}
}

// The bubble's clock moves only while every goroutine sleeps, so the line always
// lands inside the window and the window always ends on time.
func TestRunWatchShipsLinesAppendedDuringTheWindowThenExits(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const window = time.Second
		root := t.TempDir()
		transcript := filepath.Join(root, "watched.jsonl")
		// Files get real mtimes, so stamp each write with the bubble's clock.
		if err := errors.Join(os.WriteFile(transcript, []byte("{\"n\":1}\n{\"n\":2}\n"), 0o644), os.Chtimes(transcript, time.Now(), time.Now())); err != nil {
			t.Fatal(err)
		}
		state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
		if err != nil {
			t.Fatal(err)
		}
		defer state.Close()
		uploads := &fakeUploads{}
		runner := newRunner(t, root, uploads, state)
		runner.Now = nil // the bubble's clock, as in production

		started := time.Now()
		var out, errOut bytes.Buffer
		var code int
		var ran time.Duration
		exited := make(chan struct{})
		go func() {
			defer close(exited)
			code = runWatch(runner, window, 20*time.Millisecond, 20*time.Millisecond, 10*time.Minute, &out, &errOut)
			ran = time.Since(started)
		}()
		// Also on failure: the bubble's clock stops once the test function returns.
		defer func() { <-exited }()

		time.Sleep(window / 2)
		synctest.Wait()
		if len(uploads.batches) != 1 {
			t.Fatalf("the first pass sent %d batches, want 1", len(uploads.batches))
		}
		f, err := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.WriteString("{\"n\":3}\n")
		if err := errors.Join(writeErr, f.Close(), os.Chtimes(transcript, time.Now(), time.Now())); err != nil {
			t.Fatal(err)
		}
		<-exited
		if code != 0 {
			t.Fatalf("code=%d stderr=%q out=%q", code, errOut.String(), out.String())
		}
		if ran < window-20*time.Millisecond || ran > window {
			t.Fatalf("the watch window must run for %s, ran %s", window, ran)
		}
		if len(uploads.batches) != 2 {
			t.Fatalf("want the initial batch and the appended line, got %d uploads", len(uploads.batches))
		}
		if !strings.Contains(out.String(), "Agent sessions watch complete:") || !strings.Contains(out.String(), "lines=3") {
			t.Fatalf("watch summary missing: %q", out.String())
		}
	})
}

func TestRunWatchFailsLoudlyWhenTheAppRefuses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		env, root := cliEnv(t)
		args := append([]string{"--watch", "10m", "--interval", "20ms"}, stateArgs(root)...)
		started := time.Now()
		code, _, errOut := runCLI(t, args, env, ingestclient.Config{BaseURL: "http://127.0.0.1:1", Token: "secret"})
		if code != 1 || errOut == "" {
			t.Fatalf("code=%d stderr=%q", code, errOut)
		}
		// On the bubble's clock the ingest client's own retries take seconds;
		// the window is minutes.
		if time.Since(started) > time.Minute {
			t.Fatal("a failed pass must end the window so the wrapper records the failure")
		}
	})
}

func TestRunWatchRejectsANonPositiveInterval(t *testing.T) {
	t.Parallel()
	env, root := cliEnv(t)
	code, _, _ := runCLI(t, append([]string{"--watch", "1s", "--interval", "0s"}, stateArgs(root)...), env, ingestclient.Config{BaseURL: "http://x", Token: "t"})
	if code != 2 {
		t.Fatalf("code=%d", code)
	}
}

func TestRunWatchRejectsANonPositiveMaxInterval(t *testing.T) {
	t.Parallel()
	env, root := cliEnv(t)
	code, _, _ := runCLI(t, append([]string{"--watch", "1s", "--max-interval", "0s"}, stateArgs(root)...), env, ingestclient.Config{BaseURL: "http://x", Token: "t"})
	if code != 2 {
		t.Fatalf("code=%d", code)
	}
}

func TestRunnerReuploadsTruncatedFile(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	transcript := filepath.Join(root, "trunc.jsonl")
	os.WriteFile(transcript, []byte("{\"a\":1}\n{\"a\":2}\n{\"a\":3}\n"), 0o644)
	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := newRunner(t, root, uploads, state)
	runner.SkipUnchanged = true

	if s, err := runner.Sync(); err != nil || s.LinesSelected != 3 {
		t.Fatalf("first = %+v, %v", s, err)
	}
	os.WriteFile(transcript, []byte("{\"a\":9}\n"), 0o644)
	s, err := runner.Sync()
	if err != nil || s.LinesSelected != 1 || len(uploads.batches) != 2 {
		t.Fatalf("truncated file must be re-read from start: %+v, %v, batches=%d", s, err, len(uploads.batches))
	}
	if got := uploads.batches[1][0]["record"].(map[string]any)["line"].(map[string]any)["a"].(float64); got != 9 {
		t.Fatalf("got line a=%v, want 9", got)
	}
}

// A moved mtime at the committed size (a torn stat under load, or a touch)
// ships nothing, in a running watcher and after a restart; a later append
// ships only the new line.
func TestRunnerMtimeOnlyChangeShipsNothingThenAppendShipsTail(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	transcript := filepath.Join(root, "torn.jsonl")
	t1 := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	t2 := t1.Add(5 * time.Second)
	t3 := t1.Add(10 * time.Second)
	if err := os.WriteFile(transcript, []byte("{\"a\":1}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(transcript, t1, t1); err != nil {
		t.Fatal(err)
	}

	statePath := filepath.Join(t.TempDir(), "s.sqlite")
	state1, err := OpenState(statePath, "z@x")
	if err != nil {
		t.Fatal(err)
	}
	uploads := &fakeUploads{}
	r1 := newRunner(t, root, uploads, state1)
	r1.SkipUnchanged = true
	if s, err := r1.Sync(); err != nil || s.LinesSelected != 1 || len(uploads.batches) != 1 {
		t.Fatalf("initial sync = %+v, %v, batches=%d", s, err, len(uploads.batches))
	}

	// mtime moves while the size stays at the committed offset.
	if err := os.Chtimes(transcript, t2, t2); err != nil {
		t.Fatal(err)
	}
	if s, err := r1.Sync(); err != nil || s.LinesSelected != 0 || len(uploads.batches) != 1 {
		t.Fatalf("an mtime-only change must ship nothing in-process: %+v, %v, batches=%d", s, err, len(uploads.batches))
	}
	state1.Close()

	// Move it again and restart: a fresh State and Runner still ship nothing.
	if err := os.Chtimes(transcript, t3, t3); err != nil {
		t.Fatal(err)
	}
	state2, err := OpenState(statePath, "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state2.Close()
	r2 := newRunner(t, root, uploads, state2)
	r2.SkipUnchanged = true
	if s, err := r2.Sync(); err != nil || s.LinesSelected != 0 || len(uploads.batches) != 1 {
		t.Fatalf("touch across restart must ship nothing: %+v, %v, batches=%d", s, err, len(uploads.batches))
	}

	// Append a second line: only it (seq 1) ships.
	f, err := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("{\"a\":2}\n"); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if s, err := r2.Sync(); err != nil || s.LinesSelected != 1 || len(uploads.batches) != 2 {
		t.Fatalf("an append after an mtime-only change must ship only the new line: %+v, %v, batches=%d", s, err, len(uploads.batches))
	}
	rec := uploads.batches[1][0]["record"].(map[string]any)
	if rec["seq"].(float64) != 1 || rec["line"].(map[string]any)["a"].(float64) != 2 {
		t.Fatalf("unexpected appended record: %v", rec)
	}
}

// Inside the settle window a source is re-checked rather than remembered, so a
// store write in the same mtime tick as the read is not missed.
func TestRunnerDoesNotRememberAnUnsettledSource(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	transcript := filepath.Join(root, "recent.jsonl")
	now := time.Date(2026, 5, 21, 12, 0, 10, 0, time.UTC)
	os.WriteFile(transcript, []byte("{\"a\":1}\n"), 0o644)
	// File mtime is only 500ms old — inside the 2s settle window.
	os.Chtimes(transcript, now.Add(-500*time.Millisecond), now.Add(-500*time.Millisecond))

	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := newRunner(t, root, uploads, state)
	runner.SkipUnchanged = true
	runner.MtimeSettleWindow = 2 * time.Second
	runner.Now = func() time.Time { return now }

	if s, err := runner.Sync(); err != nil || s.LinesSelected != 1 {
		t.Fatalf("first = %+v, %v", s, err)
	}
	// Still inside settle window: must not be skipped yet.
	s2, err := runner.Sync()
	if err != nil || s2.FilesUnchanged != 0 {
		t.Fatalf("unsettled file must not be marked unchanged: %+v, %v", s2, err)
	}
	// Advance clock past settle window: pass 3 marks it caught up, pass 4 skips it.
	now = now.Add(5 * time.Second)
	if _, err := runner.Sync(); err != nil {
		t.Fatal(err)
	}
	s4, err := runner.Sync()
	if err != nil || s4.FilesUnchanged != 1 {
		t.Fatalf("settled file must be skipped: %+v, %v", s4, err)
	}
}

func TestRunnerDoesNotReuploadAfterARestart(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	transcript := filepath.Join(root, "persist.jsonl")
	oldTime := time.Date(2026, 5, 20, 12, 0, 0, 0, time.UTC)
	os.WriteFile(transcript, []byte("{\"a\":1}\n"), 0o644)
	os.Chtimes(transcript, oldTime, oldTime)

	statePath := filepath.Join(t.TempDir(), "s.sqlite")
	state1, _ := OpenState(statePath, "z@x")
	uploads := &fakeUploads{}
	r1 := newRunner(t, root, uploads, state1)
	r1.SkipUnchanged = true
	if s, err := r1.Sync(); err != nil || s.LinesSelected != 1 {
		t.Fatalf("run 1 = %+v, %v", s, err)
	}
	state1.Close()

	// Simulate a 5-minute restart: fresh State and fresh Runner.
	state2, _ := OpenState(statePath, "z@x")
	defer state2.Close()
	r2 := newRunner(t, root, uploads, state2)
	r2.SkipUnchanged = true
	s2, err := r2.Sync()
	if err != nil || s2.LinesSelected != 0 || len(uploads.batches) != 1 {
		t.Fatalf("a fresh Runner must not re-upload an unchanged file: %+v, %v", s2, err)
	}

	// Now append while running; must still be picked up.
	f, _ := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0o644)
	f.WriteString("{\"a\":2}\n")
	f.Close()
	s3, err := r2.Sync()
	if err != nil || s3.LinesSelected != 1 || len(uploads.batches) != 2 {
		t.Fatalf("appended file after restart must upload: %+v, %v", s3, err)
	}
}

func TestRunWatchBacksOffFromPassOneWhenAlreadyIdle(t *testing.T) {
	t.Parallel()
	env, root := cliEnv(t)
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	transcript := filepath.Join(root, "claude", "project-a", "11111111-2222-3333-4444-555555555555.jsonl")
	// Backdate the transcript past idle-after BEFORE seeding so the committed
	// signature matches the old mtime and pass 1 starts genuinely idle (like
	// porygon after a 5-minute restart).
	oldTime := time.Now().Add(-20 * time.Minute)
	if err := os.Chtimes(transcript, oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if code, _, errOut := runCLI(t, stateArgs(root), env, cfg); code != 0 {
		t.Fatalf("seed run failed: code=%d stderr=%q", code, errOut)
	}

	// Idle watch for 600ms with 20ms interval and 250ms max-interval:
	// already idle past 10m so it backs off from pass 1 (<= 5 passes in 600ms).
	args := append([]string{"--watch", "600ms", "--interval", "20ms", "--max-interval", "250ms"}, stateArgs(root)...)
	started := time.Now()
	code, out, errOut := runCLI(t, args, env, cfg)
	elapsed := time.Since(started)
	if code != 0 {
		t.Fatalf("code=%d stderr=%q out=%q", code, errOut, out)
	}
	if elapsed < 500*time.Millisecond {
		t.Fatalf("idle watch must not exit early, ran %s", elapsed)
	}
	if passes := parseWatchPasses(t, out); passes == 0 || passes > 5 {
		t.Fatalf("idle watch must back off from pass 1: got passes=%d in %s (out=%q)", passes, elapsed, out)
	}
}

// A line landing while the watcher is backed off puts it back at the base
// interval. The bubble's clock moves only while every goroutine sleeps, so each
// landing time is exact however slow the machine is.
func TestRunWatchResetsToBaseIntervalAfterBackoffOnActivity(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const (
			interval    = 2 * time.Second
			maxInterval = 30 * time.Second
			idleAfter   = 10 * time.Minute
		)
		root := t.TempDir()
		transcript := filepath.Join(root, "watched.jsonl")
		// Files get real mtimes, so stamp each write with the bubble's clock.
		appendLine := func(line string, at time.Time) {
			t.Helper()
			f, err := os.OpenFile(transcript, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			_, writeErr := f.WriteString(line + "\n")
			if err := errors.Join(writeErr, f.Close(), os.Chtimes(transcript, at, at)); err != nil {
				t.Fatal(err)
			}
		}
		appendLine(`{"n":1}`, time.Now().Add(-2*idleAfter))

		state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
		if err != nil {
			t.Fatal(err)
		}
		defer state.Close()
		uploads := &fakeUploads{}
		runner := newRunner(t, root, uploads, state)
		runner.Now = nil // the bubble's clock, as in production
		if s, err := runner.Sync(); err != nil || s.LinesSelected != 1 {
			t.Fatalf("seed = %+v, %v", s, err)
		}

		started := time.Now()
		landed := make(chan time.Duration, 8)
		runner.Upload = func(gz []byte, exportedAt time.Time) (ingestclient.StoredObject, error) {
			landed <- time.Since(started)
			return uploads.upload(gz, exportedAt)
		}
		var out, errOut bytes.Buffer
		code := -1
		exited := make(chan struct{})
		go func() {
			defer close(exited)
			code = runWatch(runner, 2*time.Minute, interval, maxInterval, idleAfter, &out, &errOut)
		}()
		// Also on failure: the bubble's clock stops once the test function returns.
		defer func() { <-exited }()

		// Pass 1 finds the host idle and backs off, so a line written during
		// that pause waits for the end of the max interval.
		time.Sleep(5 * time.Second)
		appendLine(`{"n":2}`, time.Now())
		if got := <-landed; got != maxInterval {
			t.Fatalf("line written while backed off landed at %s, want %s: the watcher was not backed off", got, maxInterval)
		}
		// That activity resets the pause: the next line lands one base interval later.
		synctest.Wait()
		appendLine(`{"n":3}`, time.Now())
		if got := <-landed; got != maxInterval+interval {
			t.Fatalf("after activity woke a backed-off watcher, the next line took %s, want the %s base interval", got-maxInterval, interval)
		}
		if <-exited; code != 0 {
			t.Fatalf("code=%d stderr=%q out=%q", code, errOut.String(), out.String())
		}
		if len(uploads.batches) != 3 {
			t.Fatalf("expected 3 uploads (seed + 2 appends), got %d", len(uploads.batches))
		}
	})
}

// Empty directories back off from pass 1, and far-future mtimes are ignored
// when computing LatestModTime so they cannot defeat backoff.
func TestRunWatchBacksOffWithNoFilesAndIgnoresFutureMtimes(t *testing.T) {
	t.Parallel()
	// 1) Zero files: backs off immediately from pass 1.
	root := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		// Passes at 0, 200 and 400 ms, and the last at the end of the window.
		if passes, _ := watchPasses(t, newRunner(t, root, &fakeUploads{}, nil), 450*time.Millisecond, 20*time.Millisecond, 200*time.Millisecond); passes != 4 {
			t.Fatalf("zero-file host must back off from pass 1: passes=%d, want 4", passes)
		}
	})

	// 2) Future-dated mtime must not pin LatestModTime and defeat backoff.
	futurePath := filepath.Join(root, "future.jsonl")
	os.WriteFile(futurePath, []byte("{\"n\":1}\n"), 0o644)
	farFuture := time.Now().Add(24 * time.Hour)
	if err := os.Chtimes(futurePath, farFuture, farFuture); err != nil {
		t.Fatal(err)
	}
	runner := newRunner(t, root, &fakeUploads{}, nil)
	s, err := runner.Sync()
	if err != nil {
		t.Fatal(err)
	}
	if !s.LatestModTime.IsZero() {
		t.Fatalf("far-future mtime must be ignored for LatestModTime, got %s", s.LatestModTime)
	}
}

// watchPasses watches runner's files, which must all be uploaded already, for one
// window in a synctest bubble, and returns how many passes it made. The clock
// there stands still during a pass, so a busy machine makes as many as a quiet one.
func watchPasses(t *testing.T, runner *Runner, window, interval, maxInterval time.Duration) (int, string) {
	t.Helper()
	runner.Now = nil // the bubble's clock, as in production
	var out, errOut bytes.Buffer
	if code := runWatch(runner, window, interval, maxInterval, 10*time.Minute, &out, &errOut); code != 0 {
		t.Fatalf("code=%d stderr=%q out=%q", code, errOut.String(), out.String())
	}
	if !strings.Contains(out.String(), "lines=0 ") {
		t.Fatalf("expected 0 new lines on seeded watch, got %q", out.String())
	}
	return parseWatchPasses(t, out.String()), out.String()
}

func parseWatchPasses(t *testing.T, out string) int {
	t.Helper()
	for _, field := range strings.Fields(out) {
		if strings.HasPrefix(field, "passes=") {
			n := 0
			for _, ch := range strings.TrimPrefix(field, "passes=") {
				if ch < '0' || ch > '9' {
					t.Fatalf("unexpected passes token %q in %q", field, out)
				}
				n = n*10 + int(ch-'0')
			}
			return n
		}
	}
	t.Fatalf("passes= not found in %q", out)
	return 0
}

// A transcript modified seconds ago (< idle-after) and already uploaded
// must keep runWatch at the base interval across multiple idle passes.
func TestRunWatchStaysAtBaseIntervalForRecentlyModifiedTranscript(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		root := t.TempDir()
		transcript := filepath.Join(root, "watched.jsonl")
		recent := time.Now().Add(-10 * time.Second)
		if err := errors.Join(os.WriteFile(transcript, []byte("{\"n\":1}\n"), 0o644), os.Chtimes(transcript, recent, recent)); err != nil {
			t.Fatal(err)
		}
		state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
		if err != nil {
			t.Fatal(err)
		}
		defer state.Close()
		runner := newRunner(t, root, &fakeUploads{}, state)
		if s, err := runner.Sync(); err != nil || s.LinesSelected != 1 {
			t.Fatalf("seed = %+v, %v", s, err)
		}
		// Pass 1 uploads 0 lines; only the on-disk recent mtime keeps the watcher
		// at 15ms instead of backing off to 250ms (which would yield <= 3 passes).
		const window, interval = 300 * time.Millisecond, 15 * time.Millisecond
		if passes, out := watchPasses(t, runner, window, interval, 250*time.Millisecond); passes != int(window/interval)+1 {
			t.Fatalf("recently modified transcript must stay at base interval: got passes=%d (want %d, out=%q)", passes, window/interval+1, out)
		}
	})
}

// L1: a host with an OpenClaw SQLite store never backs off even when the store
// and transcripts have been idle past --idle-after; the same host without a
// store backs off from pass 1.
func TestRunWatchNeverBacksOffWhenOpenClawStorePresent(t *testing.T) {
	t.Parallel()
	t.Run("with_idle_store_stays_at_base_interval", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			old := time.Now().Add(-20 * time.Minute)
			root := t.TempDir()
			db, dirs := newOpenClawStore(t, root)
			if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
				t.Fatal(err)
			}
			addEvent(t, db, "sess-1", 0, `{"type":"message","n":0}`)
			dirs.ClaudeProjects = filepath.Join(root, "claude")
			transcript := filepath.Join(dirs.ClaudeProjects, "watched.jsonl")
			if err := errors.Join(os.MkdirAll(dirs.ClaudeProjects, 0o755), os.WriteFile(transcript, []byte("{\"n\":1}\n"), 0o644)); err != nil {
				t.Fatal(err)
			}
			for _, path := range []string{dirs.OpenClawStore, dirs.OpenClawStore + "-wal", transcript} {
				if err := os.Chtimes(path, old, old); err != nil {
					t.Fatal(err)
				}
			}
			state, err := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
			if err != nil {
				t.Fatal(err)
			}
			defer state.Close()
			runner := storeRunner(t, dirs, &fakeUploads{}, state)
			if s, err := runner.Sync(); err != nil || s.LinesSelected != 2 {
				t.Fatalf("seed = %+v, %v", s, err)
			}
			const window, interval = 300 * time.Millisecond, 15 * time.Millisecond
			if passes, out := watchPasses(t, runner, window, interval, 250*time.Millisecond); passes != int(window/interval)+1 {
				t.Fatalf("host with idle OpenClaw store must stay at base interval: got passes=%d (want %d, out=%q)", passes, window/interval+1, out)
			}
		})
	})

	t.Run("without_store_backs_off", func(t *testing.T) {
		t.Parallel()
		env, root := cliEnv(t)
		transcript := filepath.Join(root, "claude", "project-a", "11111111-2222-3333-4444-555555555555.jsonl")
		old := time.Now().Add(-20 * time.Minute)
		if err := os.Chtimes(transcript, old, old); err != nil {
			t.Fatal(err)
		}
		app := testfixtures.NewFakeApp(t)
		cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
		if code, _, errOut := runCLI(t, stateArgs(root), env, cfg); code != 0 {
			t.Fatalf("seed run failed: code=%d stderr=%q", code, errOut)
		}

		args := append([]string{"--watch", "300ms", "--interval", "15ms", "--max-interval", "250ms", "--idle-after", "10m"}, stateArgs(root)...)
		code, out, errOut := runCLI(t, args, env, cfg)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q out=%q", code, errOut, out)
		}
		if passes := parseWatchPasses(t, out); passes > 4 {
			t.Fatalf("host without OpenClaw store must back off: got passes=%d (want <=4, out=%q)", passes, out)
		}
	})
}

// An OpenClaw store with a live WAL file must be skipped under the 2s settle window
// (signatureOf combines db + wal mtimes; isSettled must check real max mtime, not hash).
func TestRunnerSkipsOpenClawStoreWithWALUnderSettleWindow(t *testing.T) {
	t.Parallel()
	db, dirs := newOpenClawStore(t, t.TempDir())
	if _, err := db.Exec("PRAGMA journal_mode=WAL"); err != nil {
		t.Fatal(err)
	}
	addEvent(t, db, "sess-1", 0, `{"type":"message","n":0}`)
	addEvent(t, db, "sess-1", 1, `{"type":"message","n":1}`)
	walPath := dirs.OpenClawStore + "-wal"
	if _, err := os.Stat(walPath); err != nil {
		t.Fatalf("expected WAL file %s to exist: %v", walPath, err)
	}
	// Backdate both DB and WAL past the 2s settle window so pass 1 settles immediately.
	settled := time.Now().Add(-10 * time.Second)
	for _, path := range []string{dirs.OpenClawStore, walPath} {
		if err := os.Chtimes(path, settled, settled); err != nil {
			t.Fatal(err)
		}
	}

	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := storeRunner(t, dirs, uploads, state)
	runner.SkipUnchanged = true
	runner.MtimeSettleWindow = defaultMtimeSettleWindow
	runner.Now = func() time.Time { return time.Now().UTC() }

	first, err := runner.Sync()
	if err != nil || first.LinesSelected != 2 {
		t.Fatalf("first pass = %+v, %v", first, err)
	}
	second, err := runner.Sync()
	if err != nil || second.LinesSelected != 0 || second.FilesUnchanged != 1 {
		t.Fatalf("WAL OpenClaw store must be skipped under settle window: %+v, %v", second, err)
	}
	addEvent(t, db, "sess-1", 2, `{"type":"message","n":2}`)
	third, err := runner.Sync()
	if err != nil || third.LinesSelected != 1 {
		t.Fatalf("WAL OpenClaw store must be re-read after new event: %+v, %v", third, err)
	}
}

// argonMetaCache must not cache a failed SQLite read.
func TestArgonMetaCacheDoesNotCacheFailedSQLiteRead(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, "conversation_summaries.db")
	// Write a corrupt/unreadable SQLite file so the first read fails.
	if err := os.WriteFile(dbPath, []byte("not a sqlite db"), 0o644); err != nil {
		t.Fatal(err)
	}
	var cache argonMetaCache
	if got := cache.summariesFor(root); len(got) != 0 {
		t.Fatalf("corrupt db returned %v", got)
	}
	if _, cached := cache.byDB[dbPath]; cached {
		t.Fatal("failed SQLite read must not be cached")
	}
}

// Symlinked .jsonl files must be skipped (matching lstat semantics).
func TestDiscoverSkipsSymlinkedJSONL(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	realFile := filepath.Join(t.TempDir(), "real.jsonl")
	os.WriteFile(realFile, []byte("{\"n\":1}\n"), 0o644)
	link := filepath.Join(root, "linked.jsonl")
	if err := os.Symlink(realFile, link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	logs := filepath.Join(root, "brain", "sess-1", ".system_generated", "logs")
	os.MkdirAll(logs, 0o755)
	if err := os.Symlink(realFile, filepath.Join(logs, argonTranscriptName)); err != nil {
		t.Fatal(err)
	}
	if files := Discover(Dirs{ClaudeProjects: root, ArgonSessions: filepath.Join(root, "brain")}); len(files) != 0 {
		t.Fatalf("symlinked .jsonl must be skipped, got %v", files)
	}
}

func TestRunnerStateLossReuploadsCleanly(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	os.WriteFile(filepath.Join(root, "loss.jsonl"), []byte("{\"a\":1}\n{\"a\":2}\n"), 0o644)
	statePath := filepath.Join(t.TempDir(), "s.sqlite")
	state1, _ := OpenState(statePath, "z@x")
	uploads := &fakeUploads{}
	r1 := newRunner(t, root, uploads, state1)
	r1.SkipUnchanged = true
	if s, err := r1.Sync(); err != nil || s.LinesSelected != 2 {
		t.Fatalf("run 1 = %+v, %v", s, err)
	}
	state1.Close()

	// Simulate state loss: remove the state DB completely.
	if err := os.Remove(statePath); err != nil {
		t.Fatal(err)
	}
	state2, err := OpenState(statePath, "z@x")
	if err != nil {
		t.Fatal(err)
	}
	defer state2.Close()
	r2 := newRunner(t, root, uploads, state2)
	r2.SkipUnchanged = true
	s2, err := r2.Sync()
	if err != nil || s2.LinesSelected != 2 || len(uploads.batches) != 2 {
		t.Fatalf("after state loss, all lines must re-upload: %+v, %v, batches=%d", s2, err, len(uploads.batches))
	}
}

// A state file with or without the last_mtime_ns/last_inode columns an
// earlier release added ships nothing on upgrade and commits later appends.
func TestOpenStateAcceptsFileStateWithOrWithoutSignatureColumns(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		createSQL string
		insertSQL string
	}{
		{
			name: "without_signature_columns",
			createSQL: `CREATE TABLE file_state (
				path TEXT PRIMARY KEY,
				uploaded_offset INTEGER NOT NULL DEFAULT 0,
				uploaded_lines INTEGER NOT NULL DEFAULT 0,
				last_uploaded_at TEXT NOT NULL DEFAULT ''
			)`,
			insertSQL: `INSERT INTO file_state VALUES (?, ?, 1, '2026-05-20T12:00:00+00:00')`,
		},
		{
			name: "with_signature_columns",
			createSQL: `CREATE TABLE file_state (
				path TEXT PRIMARY KEY,
				uploaded_offset INTEGER NOT NULL DEFAULT 0,
				uploaded_lines INTEGER NOT NULL DEFAULT 0,
				last_uploaded_at TEXT NOT NULL DEFAULT '',
				last_mtime_ns INTEGER NOT NULL DEFAULT 0,
				last_inode INTEGER NOT NULL DEFAULT 0
			)`,
			insertSQL: `INSERT INTO file_state VALUES (?, ?, 1, '2026-05-20T12:00:00+00:00', 12345, 67890)`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			transcript := filepath.Join(root, "existing.jsonl")
			content := []byte("{\"a\":1}\n")
			if err := os.WriteFile(transcript, content, 0o644); err != nil {
				t.Fatal(err)
			}
			statePath := filepath.Join(t.TempDir(), "state.sqlite")
			rawDB, err := common.OpenSQLite(statePath)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rawDB.Exec(`
				CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT '');
				INSERT INTO metadata VALUES ('schema_version', '1'), ('account', 'z@x');
			`); err != nil {
				t.Fatal(err)
			}
			if _, err := rawDB.Exec(tc.createSQL); err != nil {
				t.Fatal(err)
			}
			if _, err := rawDB.Exec(tc.insertSQL, transcript, int64(len(content))); err != nil {
				t.Fatal(err)
			}
			rawDB.Close()

			state, err := OpenState(statePath, "z@x")
			if err != nil {
				t.Fatal(err)
			}
			defer state.Close()
			uploads := &fakeUploads{}
			runner := newRunner(t, root, uploads, state)
			runner.SkipUnchanged = true
			if s, err := runner.Sync(); err != nil || s.LinesSelected != 0 || len(uploads.batches) != 0 {
				t.Fatalf("must ship nothing on upgrade: %+v, %v, batches=%d", s, err, len(uploads.batches))
			}

			// Appending a new line must commit cleanly against either schema.
			f, err := os.OpenFile(transcript, os.O_APPEND|os.O_WRONLY, 0o644)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteString("{\"a\":2}\n"); err != nil {
				t.Fatal(err)
			}
			f.Close()
			if s, err := runner.Sync(); err != nil || s.LinesSelected != 1 || len(uploads.batches) != 1 {
				t.Fatalf("append after upgrade must upload 1 line: %+v, %v, batches=%d", s, err, len(uploads.batches))
			}
		})
	}
}

func TestRunnerAttachesArgonSessionMetaLazilyOnChangedTranscript(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	brain := filepath.Join(root, "brain")
	logs := filepath.Join(brain, "sess-1", ".system_generated", "logs")
	ann := filepath.Join(root, "annotations")
	os.MkdirAll(logs, 0o755)
	os.MkdirAll(ann, 0o755)
	os.WriteFile(filepath.Join(logs, "transcript_full.jsonl"), []byte("{\"step_index\":0,\"type\":\"USER_INPUT\"}\n"), 0o644)
	os.WriteFile(filepath.Join(ann, "sess-1.pbtxt"), []byte("title: \"Lazy Meta Test\"\n"), 0o644)

	state, _ := OpenState(filepath.Join(t.TempDir(), "s.sqlite"), "z@x")
	defer state.Close()
	uploads := &fakeUploads{}
	runner := &Runner{
		Account: "z@x", Device: "mew-dev",
		Dirs:          Dirs{ArgonSessions: brain},
		Upload:        uploads.upload,
		Logger:        &common.RecordingLogger{},
		State:         state,
		SkipUnchanged: true,
		Now:           func() time.Time { return time.Date(2026, 5, 21, 12, 0, 0, 0, time.UTC) },
	}
	s, err := runner.Sync()
	if err != nil || s.LinesSelected != 1 || len(uploads.batches) != 1 {
		t.Fatalf("argon sync = %+v, %v, batches=%d", s, err, len(uploads.batches))
	}
	rec := uploads.batches[0][0]["record"].(map[string]any)
	sess, ok := rec["session"].(map[string]any)
	if !ok || sess["title"] != "Lazy Meta Test" {
		t.Fatalf("argon session meta missing from uploaded record: %v", rec)
	}
}
