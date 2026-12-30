package agentsessions

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/zachlatta/personal-data-warehouse/app/internal/ingestclient"
	"github.com/zachlatta/personal-data-warehouse/app/internal/uploaders/common"
)

func TestBurstSessionDeviceMarkerOverridesCollectorDevice(t *testing.T) {
	home := t.TempDir()
	const (
		boxID     = "aaaaaaaa-0000-4000-8000-000000000001"
		sessionID = "bbbbbbbb-0000-4000-8000-000000000002"
		boxHost   = "devbox-20261230-abc123"
		collector = "collector-host"
	)

	writePrivate := func(rel, body string) {
		t.Helper()
		p := filepath.Join(home, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	// Local collector session (no marker -> uses collector device).
	writePrivate(".claude/projects/local-app/local-s1.jsonl", `{"type":"user","timestamp":"2026-12-30T10:00:00Z","message":{"role":"user","content":"hi"}}`+"\n")

	// Relayed burst devbox sessions across Claude, Codex, Pi, and Argon run exports.
	writePrivate(".claude/projects/intelligence-run-"+boxID+"/"+burstDeviceFile, boxHost+"\n")
	writePrivate(".claude/projects/intelligence-run-"+boxID+"/app/burst-claude.jsonl", `{"type":"user","timestamp":"2026-12-30T11:00:00Z","message":{"role":"user","content":"burst"}}`+"\n")

	writePrivate(".codex/sessions/intelligence-run-"+boxID+"/"+burstDeviceFile, boxHost+"\n")
	writePrivate(".codex/sessions/intelligence-run-"+boxID+"/2026/12/30/rollout-2026-12-30T11-00-00-cccccccc-0000-4000-8000-000000000003.jsonl",
		`{"timestamp":"2026-12-30T11:01:00Z","type":"event_msg","payload":{"type":"user_message","message":"hi"}}`+"\n")

	writePrivate(".pi/agent/sessions/intelligence-run-"+boxID+"/"+burstDeviceFile, boxHost+"\n")
	writePrivate(".pi/agent/sessions/intelligence-run-"+boxID+"/app/2026-12-30_dddddddd-0000-4000-8000-000000000004.jsonl",
		`{"timestamp":"2026-12-30T11:02:00Z","role":"user","content":"hi"}`+"\n")

	argonRoot := filepath.Join(home, ".intelligence", "antigravity-sessions")
	if err := os.MkdirAll(argonRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	argonDir := filepath.Join(".intelligence", "antigravity-sessions", "intelligence-run-"+boxID+"-"+sessionID)
	writePrivate(filepath.Join(argonDir, burstDeviceFile), boxHost+"\n")
	writePrivate(filepath.Join(argonDir, ".system_generated", "logs", "transcript_full.jsonl"),
		`{"type":"user","timestamp":"2026-12-30T11:03:00Z","text":"hi"}`+"\n")

	dirs := Dirs{
		ClaudeProjects:  filepath.Join(home, ".claude", "projects"),
		CodexSessions:   filepath.Join(home, ".codex", "sessions"),
		PiSessions:      filepath.Join(home, ".pi", "agent", "sessions"),
		ArgonRunExports: argonRoot,
	}

	uploads := &fakeUploads{}
	var observed []ingestclient.SourceObservation
	runner := &Runner{
		Account: "z@example.com",
		Device:  collector,
		Dirs:    dirs,
		Logger:  &common.RecordingLogger{},
		Now:     func() time.Time { return time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC) },
		Upload:  uploads.upload,
		Observe: func(obs ingestclient.SourceObservation) (map[string]any, error) {
			observed = append(observed, obs)
			return nil, nil
		},
	}

	if _, err := runner.Sync(); err != nil {
		t.Fatalf("Sync: %v", err)
	}
	bySession := map[string]string{}
	for _, batch := range uploads.batches {
		for _, rec := range batch {
			inner, _ := rec["record"].(map[string]any)
			sid, _ := inner["session_id"].(string)
			dev, _ := rec["device"].(string)
			bySession[sid] = dev
		}
	}

	want := map[string]string{
		"local-s1":                                    collector,
		"burst-claude":                                boxHost,
		"cccccccc-0000-4000-8000-000000000003":        boxHost,
		"dddddddd-0000-4000-8000-000000000004":        boxHost,
		"intelligence-run-" + boxID + "-" + sessionID: boxHost,
	}
	for sid, wantDev := range want {
		if got := bySession[sid]; got != wantDev {
			t.Errorf("session %s device = %q, want %q", sid, got, wantDev)
		}
	}

	// C11 observation for the collector host should see only the collector's own 10:00:00Z Claude
	// session, not the burst devbox's newer 11:00:00Z-11:03:00Z sessions.
	byPipeline := map[string]ingestclient.SourceObservation{}
	for _, o := range observed {
		byPipeline[o.Pipeline] = o
	}
	claudeObs := byPipeline[ClaudeCodeTool]
	if claudeObs.NewestID != "local-s1" || claudeObs.NewestAt != "2026-12-30T10:00:00+00:00" {
		t.Errorf("claude_code observation = %+v, want local-s1 at 10:00:00Z", claudeObs)
	}
	if obs, ok := byPipeline[CodexTool]; ok && obs.NewestID != "" {
		t.Errorf("codex observation unexpectedly saw burst session: %+v", obs)
	}
	if obs, ok := byPipeline[PiTool]; ok && obs.NewestID != "" {
		t.Errorf("pi observation unexpectedly saw burst session: %+v", obs)
	}
	if obs, ok := byPipeline[ArgonTool]; ok && obs.NewestID != "" {
		t.Errorf("argon observation unexpectedly saw burst session: %+v", obs)
	}
}

func TestBurstSessionDeviceMarkerIgnoresSymlinksAndInvalidNames(t *testing.T) {
	home := t.TempDir()
	const boxID = "aaaaaaaa-0000-4000-8000-000000000009"
	boxDir := filepath.Join(home, ".claude", "projects", "intelligence-run-"+boxID)
	if err := os.MkdirAll(filepath.Join(boxDir, "app"), 0o700); err != nil {
		t.Fatal(err)
	}
	sess := filepath.Join(boxDir, "app", "s1.jsonl")
	if err := os.WriteFile(sess, []byte(`{"type":"user","timestamp":"2026-12-30T10:00:00Z"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Symlinked marker is ignored.
	outside := filepath.Join(t.TempDir(), "dev")
	if err := os.WriteFile(outside, []byte("devbox-sym\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(boxDir, burstDeviceFile)
	if err := os.Symlink(outside, marker); err != nil {
		t.Fatal(err)
	}
	files := Discover(Dirs{ClaudeProjects: filepath.Join(home, ".claude", "projects")})
	if len(files) != 1 || files[0].Device != "" {
		t.Fatalf("symlink marker: got %+v, want empty Device", files)
	}

	// Invalid hostname is ignored.
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, []byte("../UPPER invalid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	files = Discover(Dirs{ClaudeProjects: filepath.Join(home, ".claude", "projects")})
	if len(files) != 1 || files[0].Device != "" {
		t.Fatalf("invalid marker: got %+v, want empty Device", files)
	}
}
