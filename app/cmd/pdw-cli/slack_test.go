package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func withFakeSlack(t *testing.T, code int) *capturedLocal {
	t.Helper()
	prev := slackRun
	cap := &capturedLocal{}
	slackRun = fakeLocal(cap, code)
	t.Cleanup(func() { slackRun = prev })
	return cap
}

func TestSlackForwardsVerbAndFlagsToTheNativePublisher(t *testing.T) {
	cap := withFakeSlack(t, 0)
	var out, errBuf bytes.Buffer
	code := runSlack([]string{"publish-session", "--team-id", "T0266FRGM", "--dry-run"}, strings.NewReader(""), &out, &errBuf, isolatedEnv(t, nil), "https://w.example", "tok")
	if code != 0 {
		t.Fatalf("exit code = %d", code)
	}
	want := []string{"publish-session", "--team-id", "T0266FRGM", "--dry-run"}
	if !cap.called || !reflect.DeepEqual(cap.args, want) {
		t.Fatalf("args = %v, want %v", cap.args, want)
	}
	if cap.cfg.BaseURL != "https://w.example" || cap.cfg.Token != "tok" {
		t.Fatalf("cfg = %+v", cap.cfg)
	}
}

func TestSlackRequiresSubcommandAndPrintsHelp(t *testing.T) {
	cap := withFakeSlack(t, 0)
	var out, errBuf bytes.Buffer
	if code := runSlack(nil, strings.NewReader(""), &out, &errBuf, isolatedEnv(t, nil), "", ""); code != 2 || cap.called {
		t.Fatalf("no-args exit=%d called=%v", code, cap.called)
	}
	if !strings.Contains(errBuf.String(), "publish-session") {
		t.Fatalf("stderr did not name the subcommand: %s", errBuf.String())
	}
	out.Reset()
	if code := runSlack([]string{"--help"}, strings.NewReader(""), &out, &errBuf, isolatedEnv(t, nil), "", ""); code != 0 || cap.called {
		t.Fatalf("--help exit=%d called=%v", code, cap.called)
	}
	if !strings.Contains(out.String(), "sends nothing to Slack") || strings.Contains(out.String(), "Always Allow") {
		t.Fatalf("help: %s", out.String())
	}
}

// Slack flagged the session's polling volume, and that polling is gone. The help
// says what the session is for, and names no setting that would bring it back.
func TestSlackHelpDoesNotClaimTheSessionPolls(t *testing.T) {
	for _, gone := range []string{"with this session every", "syncs with", "SLACK_ASSET_"} {
		if strings.Contains(slackUsage, gone) {
			t.Fatalf("help still speaks of polling with the session (%q): %s", gone, slackUsage)
		}
	}
	for _, want := range []string{"Reviewed Slack writes", "nothing else does", "workspace token"} {
		if !strings.Contains(slackUsage, want) {
			t.Fatalf("help lacks %q: %s", want, slackUsage)
		}
	}
}

func TestRunDispatchesSlackWithoutAPIConfig(t *testing.T) {
	cap := withFakeSlack(t, 3)
	var out, errBuf bytes.Buffer
	code := run([]string{"slack", "publish-session"}, strings.NewReader(""), &out, &errBuf, isolatedEnv(t, nil))
	if code != 3 || !cap.called {
		t.Fatalf("exit=%d called=%v stderr=%s", code, cap.called, errBuf.String())
	}
}
