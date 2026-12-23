package muse

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/testfixtures"
)

const missingSessionID = "9a000000-0000-4000-8000-000000000001"

// runMuseLastLine runs the uploader with stdout and stderr on one stream, as
// the hook does, and returns the last line: what the heartbeat reports.
func runMuseLastLine(t *testing.T, args []string, home string, cfg ingestclient.Config) (int, string) {
	t.Helper()
	common.OverrideBeforeUploadCheck = func() string { return "" }
	t.Cleanup(func() { common.OverrideBeforeUploadCheck = nil })
	env := museEnv(home)
	var out bytes.Buffer
	code := Run(args, strings.NewReader(""), &out, &out, func(k string) string { return env[k] }, cfg)
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	return code, lines[len(lines)-1]
}

// shippedFiles is path -> deleted for every workspace record after call n.
func shippedFiles(app *testfixtures.FakeApp, n int) map[string]bool {
	out := map[string]bool{}
	for _, call := range app.Calls()[n:] {
		if call.Path != "/ingest/agent-sessions/batch" {
			continue
		}
		for _, record := range testfixtures.DecodeGzipJSONL(call.Body) {
			if record["record_type"] != "muse_file" {
				continue
			}
			inner := record["record"].(map[string]any)
			out[inner["path"].(string)] = inner["deleted"].(bool)
		}
	}
	return out
}

func rename(t *testing.T, from, to string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(from, to); err != nil {
		t.Fatal(err)
	}
}

func TestVanishedTranscriptsFailTheRunAndKeepTheManifest(t *testing.T) {
	sessions := filepath.Join("agents", "agent-"+missingSessionID, "sessions")
	cases := map[string]struct {
		change func(t *testing.T, home string)
		want   string
	}{
		"directory gone": {func(t *testing.T, home string) {
			if err := os.RemoveAll(filepath.Join(home, "agents")); err != nil {
				t.Fatal(err)
			}
		}, "agents is missing"},
		"directory empty": {func(t *testing.T, home string) {
			if err := os.RemoveAll(filepath.Join(home, "agents")); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(home, "agents"), 0o755); err != nil {
				t.Fatal(err)
			}
		}, "agents holds no files"},
		"moved inside agents": {func(t *testing.T, home string) {
			rename(t, filepath.Join(home, sessions), filepath.Join(home, "agents", "agent-"+missingSessionID, "log"))
		}, "1x agents/agent-<id>/log/<id>.jsonl"},
		"moved to a dot directory": {func(t *testing.T, home string) {
			rename(t, filepath.Join(home, "agents"), filepath.Join(home, ".store", "agents"))
		}, "agents is missing; .jsonl elsewhere: 1x .store/agents/agent-<id>/sessions/<id>.jsonl"},
		"replaced by a symlink": {func(t *testing.T, home string) {
			rename(t, filepath.Join(home, "agents"), filepath.Join(home, ".store", missingSessionID))
			if err := os.Symlink(".store/"+missingSessionID, filepath.Join(home, "agents")); err != nil {
				t.Fatal(err)
			}
		}, "agents is a symlink to .store/<id>"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			home := museHome(t)
			app := testfixtures.NewFakeApp(t)
			cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
			if code, last := runMuseLastLine(t, []string{"--home", home}, home, cfg); code != 0 {
				t.Fatalf("first run code=%d last=%q", code, last)
			}
			tc.change(t, home)
			write(t, home, "NOTES.md", []byte("new\n"))

			// Every run fails until transcripts are back, not only the first.
			for run := 1; run <= 2; run++ {
				before := len(app.Calls())
				code, last := runMuseLastLine(t, []string{"--home", home}, home, cfg)
				if code != common.ExitFailure || !strings.Contains(last, "earlier runs shipped 1 in all") || !strings.Contains(last, tc.want) {
					t.Fatalf("run %d code=%d last=%q, want %q", run, code, last, tc.want)
				}
				if len(last) > 500 || strings.Contains(last, missingSessionID) {
					t.Fatalf("error does not fit the heartbeat or names an id: %q", last)
				}
				shipped := shippedFiles(app, before)
				if _, sent := shipped[ManifestDir+"/9.json"]; sent {
					t.Fatalf("run %d touched the manifest: %v", run, shipped)
				}
				// The workspace is a separate source and still syncs.
				if deleted, sent := shipped["NOTES.md"]; run == 1 && (!sent || deleted) {
					t.Fatalf("workspace did not sync: %v", shipped)
				}
			}
		})
	}
}

func TestTheRunRecoversWhenTranscriptsReturn(t *testing.T) {
	home := museHome(t)
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	runMuseLastLine(t, []string{"--home", home}, home, cfg)
	agents, aside := filepath.Join(home, "agents"), filepath.Join(home, ".aside")
	rename(t, agents, aside)
	if code, _ := runMuseLastLine(t, []string{"--home", home}, home, cfg); code != common.ExitFailure {
		t.Fatalf("missing transcripts code=%d", code)
	}
	rename(t, aside, agents)
	if code, last := runMuseLastLine(t, []string{"--home", home}, home, cfg); code != 0 || !strings.HasPrefix(last, "Muse upload complete: transcripts=1 lines=0") {
		t.Fatalf("recovered run code=%d last=%q", code, last)
	}
}

// Each half remembers on its own: the transcript offsets alone (a manifest an
// older uploader already deleted), or the manifest alone (--no-transcripts).
func TestEitherStateAloneRemembersTheTranscripts(t *testing.T) {
	for name, tc := range map[string]struct {
		first, then []string
		want        string
	}{
		"offsets only":  {[]string{"--no-files"}, nil, "earlier runs shipped 1 in all"},
		"manifest only": {[]string{"--no-transcripts"}, []string{"--no-transcripts"}, "earlier runs published a session manifest"},
		"no files":      {nil, []string{"--no-files"}, "earlier runs shipped 1 in all"},
	} {
		t.Run(name, func(t *testing.T) {
			home := museHome(t)
			app := testfixtures.NewFakeApp(t)
			cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
			if code, last := runMuseLastLine(t, append([]string{"--home", home}, tc.first...), home, cfg); code != 0 {
				t.Fatalf("first run code=%d last=%q", code, last)
			}
			before := len(app.Calls())
			if err := os.RemoveAll(filepath.Join(home, "agents")); err != nil {
				t.Fatal(err)
			}
			code, last := runMuseLastLine(t, append([]string{"--home", home}, tc.then...), home, cfg)
			if code != common.ExitFailure || !strings.Contains(last, tc.want) {
				t.Fatalf("code=%d last=%q", code, last)
			}
			if deleted := shippedFiles(app, before)[ManifestDir+"/9.json"]; deleted {
				t.Fatal("the manifest was deleted")
			}
		})
	}
}

func TestAMuseThatNeverHadTranscriptsIsNotAFailure(t *testing.T) {
	home := t.TempDir()
	write(t, home, "MEMORY.md", []byte("# MEMORY\n"))
	app := testfixtures.NewFakeApp(t)
	cfg := ingestclient.Config{BaseURL: app.URL(), Token: "secret"}
	for run := 1; run <= 2; run++ {
		if code, last := runMuseLastLine(t, []string{"--home", home}, home, cfg); code != 0 || !strings.HasPrefix(last, "Muse upload complete") {
			t.Fatalf("run %d code=%d last=%q", run, code, last)
		}
	}
}

func TestLayoutNamesOnlyTheCommonestShapes(t *testing.T) {
	home := t.TempDir()
	for _, path := range []string{"a/1.db", "a/2.db", "b.txt", "c.txt", "d.txt", "e.txt"} {
		write(t, home, "agents/"+path, []byte("x"))
	}
	if got, want := describeTranscriptLayout(home), "agents holds 2x agents/a/<id>.db, 1x agents/b.txt, 1x agents/c.txt, 2 more layouts"; got != want {
		t.Fatalf("layout = %q, want %q", got, want)
	}
}
